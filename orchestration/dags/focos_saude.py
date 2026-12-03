"""
### focos_saude: saúde do ecossistema a cada 15 minutos

Confere cada peça e grava **uma linha por verificação** em `ops_saude`
(`sql/ops/01`). Manda e-mail só quando o status de uma verificação **muda**
em relação à última linha dela: passa a `falha` (`[focos][FALHA]`) ou sai de
`falha` (`[focos][OK]`).

| Tarefa | Mede | Falha quando |
|---|---|---|
| `api_health` | `GET /health` da API (timeout de 30 s, por causa do cold start) | Não responde 200 |
| `dataflow_estado` | Job `focos-streaming` ativo | Nunca: desligar é escolha; quem acusa é a fila |
| `pubsub_fila` | Mensagens e idade na assinatura `focos-replay-dataflow` | Mensagens esperando sem job rodando |
| `silver_frescor` | Minutos que a Silver parou antes do fim da publicação, nos dias publicados nas últimas 24 h | Job rodando e Silver parada antes do fim do replay |
| `taxa_falha_api` | Fração de `falha_api` na última hora | Acima de `SAUDE_TAXA_FALHA_MAX` |
| `job_download`, `job_replay` | Última execução dos Cloud Run Jobs | Última execução falhou |

Uma verificação que dá erro (permissão, rede) é gravada como `falha` com o
motivo, em vez de derrubar a DAG: a execução fica verde e o problema aparece
no histórico e no e-mail.

**Parâmetro `simular_falha`** (padrão `false`): disparada à mão com ele
ligado, a `api_health` é forçada a falhar, para a demo mostrar o e-mail chegando.
A próxima execução agendada volta ao normal e manda o aviso `[focos][OK]`.

Regras em `comum/regras_saude.py`; contrato em `docs/contracts.md` (Operação).
"""

import datetime as dt
import time

import requests

from comum import alertas, bigquery, config, gcp, padroes, regras_saude
from comum.compat import DAG, AirflowFailException, Param, get_current_context, task

# =============================================================================
# Constantes
# =============================================================================
TIMEOUT_HEALTH_S = 30  # A API fica com 0 instâncias: a primeira chamada acorda o serviço
VERIFICACAO_SIMULADA = "api_health"
# =============================================================================


def _protegida(nome: str, funcao) -> dict:
    """Roda a coleta; um erro nela vira uma linha de falha com o motivo."""
    try:
        return funcao()
    except Exception as erro:  # noqa: BLE001 - qualquer erro é registrado como falha da verificação
        return regras_saude.falha_ao_verificar(nome, erro)


with DAG(
    dag_id="focos_saude",
    schedule="*/15 * * * *",
    start_date=padroes.INICIO,
    catchup=False,
    max_active_runs=1,
    dagrun_timeout=dt.timedelta(minutes=14),
    default_args=padroes.argumentos(tentativas=1, espera_min=1),
    tags=padroes.tags("monitoramento"),
    doc_md=__doc__,
    params={
        "simular_falha": Param(
            False, type="boolean", description="Força a api_health a falhar, para a demo do e-mail de alerta"
        ),
    },
) as dag:

    @task
    def api_health() -> dict:
        def coletar():
            url = gcp.url_api() + "/health"
            inicio = time.monotonic()
            try:
                resposta = requests.get(url, timeout=TIMEOUT_HEALTH_S)
            except requests.RequestException as erro:
                return regras_saude.api_health(None, (time.monotonic() - inicio) * 1000, str(erro))
            milissegundos = round((time.monotonic() - inicio) * 1000, 1)
            return regras_saude.api_health(resposta.status_code, milissegundos, resposta.text[:200])

        return _protegida("api_health", coletar)

    @task
    def dataflow_estado() -> dict:
        return _protegida("dataflow_estado", lambda: regras_saude.dataflow_estado(gcp.estado_dataflow()))

    @task
    def dias_publicados() -> dict:
        """Dias publicados no tópico de produção nas últimas 24 h e o fim da última publicação.

        Os dias servem ao frescor e à taxa de falha; o fim da publicação, ao frescor.
        Um erro aqui não derruba as verificações: elas registram a falha com o motivo.
        """
        try:
            resultado = bigquery.consultar("sql/ops/consultas/08_dias_publicados_recentes.sql")[0]
            fim = resultado["fim_publicacao"]
            return {
                "dias": [dia.isoformat() for dia in resultado["dias"] or []],
                "fim_publicacao": fim.isoformat() if fim else None,
                "erro": None,
            }
        except Exception as erro:  # noqa: BLE001
            return {"dias": [], "fim_publicacao": None, "erro": f"não foi possível ler ops_replays: {erro}"}

    @task
    def pubsub_fila(estado_job: dict) -> dict:
        def coletar():
            mensagens, idade = gcp.fila_pubsub()
            rodando = estado_job["valor"] == 1
            return regras_saude.pubsub_fila(mensagens, idade, rodando, config.decimal("SAUDE_FILA_IDADE_MAX_S"))

        return _protegida("pubsub_fila", coletar)

    @task
    def silver_frescor(estado_job: dict, publicados: dict) -> dict:
        def coletar():
            if publicados["erro"]:
                raise RuntimeError(publicados["erro"])
            dias = publicados["dias"]
            atraso = None
            if dias:
                datas = [dt.date.fromisoformat(dia) for dia in dias]
                ultimo = bigquery.consultar("sql/ops/consultas/06_frescor_silver.sql", {"dias": datas})[0]["ultimo_ingerido_em"]
                fim = publicados["fim_publicacao"]
                atraso = regras_saude.atraso_silver(ultimo, dt.datetime.fromisoformat(fim) if fim else None)
            return regras_saude.silver_frescor(
                atraso, estado_job["valor"] == 1, dias, config.decimal("SAUDE_FRESCOR_MAX_MIN")
            )

        return _protegida("silver_frescor", coletar)

    @task
    def taxa_falha_api(publicados: dict) -> dict:
        def coletar():
            if publicados["erro"]:
                raise RuntimeError(publicados["erro"])
            dias = publicados["dias"]
            colunas = bigquery.colunas_inferencia_existem()
            focos = falhas = 0
            if colunas and dias:
                datas = [dt.date.fromisoformat(dia) for dia in dias]
                contagem = bigquery.consultar("sql/ops/consultas/07_taxa_falha_api.sql", {"dias": datas})[0]
                focos, falhas = contagem["focos"], contagem["falhas"]
            return regras_saude.taxa_falha_api(focos, falhas, colunas, config.decimal("SAUDE_TAXA_FALHA_MAX"))

        return _protegida("taxa_falha_api", coletar)

    @task
    def job_download() -> dict:
        def coletar():
            estado, horas = gcp.ultima_execucao_job(config.valor("JOB_DOWNLOAD"))
            return regras_saude.job("job_download", estado, horas, config.decimal("SAUDE_DOWNLOAD_MAX_H"))

        return _protegida("job_download", coletar)

    @task
    def job_replay() -> dict:
        def coletar():
            estado, horas = gcp.ultima_execucao_job(config.valor("JOB_REPLAY"))
            return regras_saude.job("job_replay", estado, horas)

        return _protegida("job_replay", coletar)

    @task(retries=0)
    def gravar_e_alertar(linhas: list[dict]) -> dict:
        """Grava as verificações e manda e-mail das mudanças. Sem novas tentativas: repetir duplicaria as linhas."""
        contexto = get_current_context()
        run_id, dag_id = contexto["run_id"], contexto["dag"].dag_id
        if contexto["params"].get("simular_falha"):
            linhas = regras_saude.simular_falha(linhas, VERIFICACAO_SIMULADA)

        anteriores = {
            linha["verificacao"]: linha["status"] for linha in bigquery.consultar("sql/ops/consultas/04_ultimo_status_saude.sql")
        }
        agora = dt.datetime.now(dt.timezone.utc).isoformat()
        bigquery.carregar_linhas(
            "ops_saude",
            [{**linha, "dag_run_id": run_id, "verificado_em": agora} for linha in linhas],
            bigquery.ESQUEMA_OPS_SAUDE,
            substituir=False,
        )

        novas_falhas, recuperadas = regras_saude.mudancas_para_email(anteriores, linhas)
        try:
            alertas.avisar_mudancas(novas_falhas, recuperadas, dag_id, run_id)
        except Exception as erro:
            # As linhas já foram gravadas: falha sem nova tentativa, e o callback tenta avisar
            raise AirflowFailException(f"Verificações gravadas, mas o e-mail de alerta falhou: {erro}") from erro

        return {
            "status": {linha["verificacao"]: linha["status"] for linha in linhas},
            "novas_falhas": [item["verificacao"] for item in novas_falhas],
            "recuperadas": [item["verificacao"] for item in recuperadas],
        }

    estado = dataflow_estado()
    publicados = dias_publicados()
    gravar_e_alertar(
        [
            api_health(),
            estado,
            pubsub_fila(estado),
            silver_frescor(estado, publicados),
            taxa_falha_api(publicados),
            job_download(),
            job_replay(),
        ]
    )
