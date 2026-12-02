"""Leituras de estado na GCP usadas pelas DAGs: Dataflow, Pub/Sub, Cloud Run, GCS.

Tudo com as credenciais da conta de serviço da VM (as mesmas da conexão
google_cloud_default). As bibliotecas do Google vêm com o provider e são
importadas dentro das funções, para a leitura das DAGs ficar rápida.
"""

import csv
import datetime as dt
import io
import logging
import time
import urllib.request

from comum import config

log = logging.getLogger(__name__)

# =============================================================================
# Constantes
# =============================================================================
JANELA_METRICA_S = 600  # As métricas do Pub/Sub chegam com uns minutos de atraso
METRICA_FILA = "pubsub.googleapis.com/subscription/num_undelivered_messages"
METRICA_IDADE = "pubsub.googleapis.com/subscription/oldest_unacked_message_age"
URL_NUMERO_PROJETO = "http://metadata.google.internal/computeMetadata/v1/project/numeric-project-id"
TIMEOUT_METADADOS_S = 5
EXECUCOES_LIDAS = 20  # Basta a página mais recente para achar o último sucesso
# =============================================================================


# --- Dataflow -------------------------------------------------------------------


def jobs_ativos(prefixo: str | None = None) -> dict[str, str]:
    """{nome: estado} dos jobs ativos cujo nome começa com o prefixo (padrão: DATAFLOW_JOB).

    O prefixo pega também o job de teste da Frente A (focos-streaming-teste,
    de pipeline/template_run.sh --teste), como o DataflowStopJobOperator.
    """
    from google.cloud import dataflow_v1beta3

    prefixo = prefixo or config.valor("DATAFLOW_JOB")
    cliente = dataflow_v1beta3.JobsV1Beta3Client()
    pedido = dataflow_v1beta3.ListJobsRequest(
        project_id=config.valor("PROJECT_ID"),
        location=config.valor("REGIAO"),
        filter=dataflow_v1beta3.ListJobsRequest.Filter.ACTIVE,
    )
    return {
        job.name: dataflow_v1beta3.JobState(job.current_state).name
        for job in cliente.list_jobs(request=pedido)
        if job.name.startswith(prefixo)
    }


def estado_dataflow() -> str | None:
    """Estado do job ativo chamado exatamente DATAFLOW_JOB (ex.: JOB_STATE_RUNNING), ou None se não há."""
    return jobs_ativos().get(config.valor("DATAFLOW_JOB"))


def dataflow_rodando() -> bool:
    return estado_dataflow() == "JOB_STATE_RUNNING"


# --- Pub/Sub (pelas métricas do Cloud Monitoring) ------------------------------


def _ultimo_ponto(cliente, metrica: str) -> int | None:
    from google.cloud import monitoring_v3

    agora = time.time()
    intervalo = monitoring_v3.TimeInterval(
        {"end_time": {"seconds": int(agora)}, "start_time": {"seconds": int(agora - JANELA_METRICA_S)}}
    )
    filtro = f'metric.type = "{metrica}" AND resource.labels.subscription_id = "{config.valor("ASSINATURA")}"'
    series = cliente.list_time_series(
        request={
            "name": f"projects/{config.valor('PROJECT_ID')}",
            "filter": filtro,
            "interval": intervalo,
            "view": monitoring_v3.ListTimeSeriesRequest.TimeSeriesView.FULL,
        }
    )
    for serie in series:
        if serie.points:  # O ponto mais recente vem primeiro
            return int(serie.points[0].value.int64_value)
    return None


def fila_pubsub() -> tuple[int, float | None]:
    """(mensagens não entregues, idade da mais antiga em segundos). Sem ponto recente = fila vazia."""
    from google.cloud import monitoring_v3

    cliente = monitoring_v3.MetricServiceClient()
    mensagens = _ultimo_ponto(cliente, METRICA_FILA) or 0
    idade = _ultimo_ponto(cliente, METRICA_IDADE)
    return mensagens, (float(idade) if idade is not None else None)


# --- Cloud Run ------------------------------------------------------------------


def _quando(campo) -> dt.datetime | None:
    """Horário de um campo Timestamp do cliente do Cloud Run (vazio vira None)."""
    if not campo:
        return None
    if isinstance(campo, dt.datetime):
        return campo if campo.tzinfo else campo.replace(tzinfo=dt.timezone.utc)
    if getattr(campo, "seconds", 0):
        return dt.datetime.fromtimestamp(campo.seconds, tz=dt.timezone.utc)
    return None


def ultima_execucao_job(nome_job: str) -> tuple[str | None, float | None]:
    """(estado da última execução, horas desde o último sucesso) de um Cloud Run Job.

    Estado: 'sucesso', 'falha', 'rodando' ou None (nunca executado).
    """
    from google.cloud import run_v2

    pai = f"projects/{config.valor('PROJECT_ID')}/locations/{config.valor('REGIAO')}/jobs/{nome_job}"
    pagina = run_v2.ExecutionsClient().list_executions(request={"parent": pai, "page_size": EXECUCOES_LIDAS})
    execucoes = sorted(
        (e for _, e in zip(range(EXECUCOES_LIDAS), pagina)),
        key=lambda e: _quando(e.create_time) or dt.datetime.min.replace(tzinfo=dt.timezone.utc),
        reverse=True,
    )
    if not execucoes:
        return None, None

    def estado(execucao) -> str:
        if not _quando(execucao.completion_time):
            return "rodando"
        return "falha" if execucao.failed_count or execucao.cancelled_count else "sucesso"

    agora = dt.datetime.now(dt.timezone.utc)
    sucesso = next((e for e in execucoes if estado(e) == "sucesso"), None)
    horas = (agora - _quando(sucesso.completion_time)).total_seconds() / 3600 if sucesso else None
    return estado(execucoes[0]), horas


def url_api() -> str:
    """URL da API no formato fixo do Cloud Run, a mesma do infra/common.sh (url_api).

    O número do projeto vem do servidor de metadados da VM; fora da GCP, do
    próprio serviço no Cloud Run.
    """
    servico, regiao = config.valor("CLOUD_RUN_SERVICO"), config.valor("REGIAO")
    try:
        pedido = urllib.request.Request(URL_NUMERO_PROJETO, headers={"Metadata-Flavor": "Google"})
        with urllib.request.urlopen(pedido, timeout=TIMEOUT_METADADOS_S) as resposta:
            numero = resposta.read().decode().strip()
        return f"https://{servico}-{numero}.{regiao}.run.app"
    except OSError:
        from google.cloud import run_v2

        nome = f"projects/{config.valor('PROJECT_ID')}/locations/{regiao}/services/{servico}"
        return run_v2.ServicesClient().get_service(name=nome).uri


# --- Cloud Storage --------------------------------------------------------------


def existe(uri_ou_objeto: str) -> bool:
    """O objeto existe no bucket? Aceita 'gs://bucket/objeto' ou só o objeto (no BUCKET)."""
    from airflow.providers.google.cloud.hooks.gcs import GCSHook

    if uri_ou_objeto.startswith("gs://"):
        bucket, objeto = config.separar_gcs(uri_ou_objeto)
    else:
        bucket, objeto = config.valor("BUCKET"), uri_ou_objeto
    return GCSHook().exists(bucket_name=bucket, object_name=objeto)


def linhas_no_manifesto(objeto: str) -> int | None:
    """Linhas de dados de um arquivo segundo o manifesto do download_inpe.py."""
    from airflow.providers.google.cloud.hooks.gcs import GCSHook

    bucket = config.valor("BUCKET")
    texto = GCSHook().download(bucket_name=bucket, object_name=config.objeto_manifesto()).decode("utf-8")
    uri = f"gs://{bucket}/{objeto}"
    for linha in csv.DictReader(io.StringIO(texto)):
        if linha.get("uri") == uri:
            return int(linha["linhas"]) if linha.get("linhas") else None
    log.warning("%s não está no manifesto", uri)
    return None
