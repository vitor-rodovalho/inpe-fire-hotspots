"""
### focos_ingestao_diaria: guarda o dia do INPE e publica no streaming

Todo dia às 10h UTC (ou à mão, com o parâmetro `dia`):

1. **`baixar`**: Cloud Run Job `job-download-inpe` com os últimos
   `INGESTAO_DIAS_DOWNLOAD` dias até o dia alvo. Roda **sempre**, mesmo com o
   Dataflow desligado: o INPE apaga os diários com uns 40 dias, e o que está
   no bucket fica. O download é idempotente, então pode repetir.
2. **`esperar_arquivo`**: o CSV do dia no bucket. O download termina com
   sucesso mesmo quando o INPE ainda não publicou o arquivo; quem confirma é o sensor.
3. **`pode_publicar`**: só segue se o Dataflow estiver rodando **e** o dia não
   estiver em `ops_replays`. Senão, a execução termina como pulada, sem erro.
4. **`publicar`**: Cloud Run Job `job-replay-focos`, **sem nova tentativa**:
   repetir uma publicação que caiu no meio duplicaria focos.
5. **`registrar_sucesso`** ou **`registrar_falha`**: grava o dia em
   `ops_replays`. Um replay que caiu no meio também é registrado e nunca é
   repetido sozinho; republicar é decisão de uma pessoa.
6. **`conferir_silver`**: espera o dia chegar na Silver (`INGESTAO_COBERTURA_MIN`
   das linhas do arquivo, em até `INGESTAO_ESPERA_SILVER_MIN` minutos).

**Parâmetros:** `dia` (`AAAA-MM-DD`, vazio = ontem em UTC) e `teste`
(publica no tópico `focos-replay-teste`, que o Dataflow de produção não lê,
registra em `focos_teste.ops_replays` e pula a conferência na Silver). Só o
job de teste da Frente A (`pipeline/template_run.sh --teste`) lê esse tópico,
se estiver ligado. Com `teste`, dá
para ensaiar a DAG inteira contra os Jobs reais sem duplicar nada.

`max_active_runs=1`: duas execuções ao mesmo tempo poderiam publicar o mesmo dia.
"""

import datetime as dt

from airflow.providers.google.cloud.sensors.gcs import GCSObjectExistenceSensor

from comum import argumentos, bigquery, config, gcp, padroes
from comum.compat import DAG, Param, PokeReturnValue, get_current_context, task
from comum.operadores import ExecutarJob

# =============================================================================
# Constantes
# =============================================================================
ESPERA_ARQUIVO = dt.timedelta(hours=3)
INTERVALO_ARQUIVO_S = 300
INTERVALO_SILVER_S = 60
TEMPO_MAXIMO_REPLAY_S = 3600  # Igual ao JOB_REPLAY_TIMEOUT do Job
# =============================================================================

with DAG(
    dag_id="focos_ingestao_diaria",
    schedule="0 10 * * *",
    start_date=padroes.INICIO,
    catchup=False,
    max_active_runs=1,
    default_args=padroes.argumentos(tentativas=2, espera_min=10),
    tags=padroes.tags("ingestao", "streaming"),
    doc_md=__doc__,
    params={
        "dia": Param("", type="string", description="Dia a baixar e publicar (AAAA-MM-DD). Vazio = ontem, em UTC"),
        "teste": Param(False, type="boolean", description="Publica no tópico de teste e grava em focos_teste"),
    },
) as dag:

    @task(multiple_outputs=True)
    def definir_dia() -> dict:
        params = get_current_context()["params"]
        dia = argumentos.dia_alvo(params.get("dia"), argumentos.hoje_utc())
        teste = bool(params.get("teste"))
        return {
            "dia": dia.isoformat(),
            "teste": teste,
            "objeto": config.objeto_diario(dia),
            "args_download": argumentos.download_diario(dia, config.inteiro("INGESTAO_DIAS_DOWNLOAD")),
            "args_replay": argumentos.replay(
                dia, config.decimal("INGESTAO_FATOR_REPLAY"), config.valor("TOPICO_TESTE") if teste else None
            ),
        }

    alvo = definir_dia()

    baixar = ExecutarJob(
        task_id="baixar",
        job_name=config.valor("JOB_DOWNLOAD"),
        argumentos=alvo["args_download"],
        retries=1,  # O Job já tenta de novo 2 vezes sozinho
    )

    esperar_arquivo = GCSObjectExistenceSensor(
        task_id="esperar_arquivo",
        bucket=config.valor("BUCKET"),
        object=alvo["objeto"],
        mode="reschedule",
        poke_interval=INTERVALO_ARQUIVO_S,
        timeout=ESPERA_ARQUIVO.total_seconds(),
    )

    @task.short_circuit
    def pode_publicar(dia: str, teste: bool) -> bool:
        if teste:
            print("Modo teste: publica no tópico de teste, que o Dataflow de produção não lê.")
            return True
        estado = gcp.estado_dataflow()
        if estado != "JOB_STATE_RUNNING":
            print(f"Dataflow sem job rodando ({estado}): o dia ficou guardado no bucket e não será publicado agora.")
            return False
        if bigquery.consultar("sql/ops/consultas/11_dia_publicado.sql", {"dia": dt.date.fromisoformat(dia)})[0]["registros"]:
            print(f"{dia} já está em ops_replays: publicar de novo duplicaria os focos.")
            return False
        return True

    publicar = ExecutarJob(
        task_id="publicar",
        job_name=config.valor("JOB_REPLAY"),
        argumentos=alvo["args_replay"],
        retries=0,  # Nunca repetir: duplicaria a parte já publicada
        timeout_seconds=TEMPO_MAXIMO_REPLAY_S,
    )

    def _registrar(dia: str, teste: bool, resultado: str) -> int | None:
        objeto = config.objeto_diario(dt.date.fromisoformat(dia))
        mensagens = gcp.linhas_no_manifesto(objeto)
        bigquery.executar(
            "sql/ops/consultas/09_registrar_replay.sql",
            {
                "dia": dt.date.fromisoformat(dia),
                "mensagens": mensagens or 0,
                "dag_run_id": get_current_context()["run_id"],
                "resultado": resultado,
            },
            teste=teste,
        )
        return mensagens

    @task(retries=3)
    def registrar_sucesso(dia: str, teste: bool) -> int | None:
        return _registrar(dia, teste, "sucesso")

    @task(retries=3, trigger_rule="one_failed")
    def registrar_falha(dia: str, teste: bool) -> None:
        _registrar(dia, teste, "falha")

    @task.sensor(poke_interval=INTERVALO_SILVER_S, timeout=config.inteiro("INGESTAO_ESPERA_SILVER_MIN") * 60,
                 mode="reschedule")
    def conferir_silver(dia: str, teste: bool, esperado: int | None) -> PokeReturnValue:
        if teste:
            return PokeReturnValue(is_done=True, xcom_value="modo teste: Silver não conferida")
        focos = bigquery.consultar("sql/ops/consultas/05_silver_do_dia.sql", {"dia": dt.date.fromisoformat(dia)})[0]["focos"]
        cobertura = focos / esperado if esperado else (1.0 if focos else 0.0)
        print(f"{dia}: {focos} focos na Silver de {esperado} linhas no arquivo ({cobertura:.1%})")
        return PokeReturnValue(
            is_done=cobertura >= config.decimal("INGESTAO_COBERTURA_MIN"),
            xcom_value={"focos": focos, "esperado": esperado, "cobertura": round(cobertura, 4)},
        )

    portao = pode_publicar(alvo["dia"], alvo["teste"])
    sucesso = registrar_sucesso(alvo["dia"], alvo["teste"])
    falha = registrar_falha(alvo["dia"], alvo["teste"])

    baixar >> esperar_arquivo >> portao >> publicar >> [sucesso, falha]
    conferir_silver(alvo["dia"], alvo["teste"], sucesso)
