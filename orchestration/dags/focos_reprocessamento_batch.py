"""
### focos_reprocessamento_batch: arquivo mensal oficial e conciliação (mensal e manual)

Todo dia 5 (o INPE publica o mensal nos primeiros dias do mês seguinte), ou à
mão com o parâmetro `mes`:

1. **`baixar_mes`**: Cloud Run Job `job-download-inpe --tipo mensal`.
2. **`esperar_arquivo`**: o CSV mensal no bucket.
3. **Bronze**: `sql/bronze/01` (tabelas externas) e `02` (recria a Bronze com
   todos os meses do bucket), conferida por `checar_bronze` (`sql/bronze/03`:
   toda linha precisa estar `ok` contra o manifesto).
4. **Silver histórica**: `sql/silver/01`, conferida por `checar_silver`
   (`sql/silver/03`). A Silver histórica só guarda dias antes do `DATA_CORTE`:
   um mês depois dele entra na Bronze, mas não na Silver (e o `sql/silver/03`
   mostra "mês sem focos na Silver", o que é esperado). A comparação de colunas
   com a Silver de streaming também acusa "diferente" depois que a Frente A
   cria as colunas de inferência; isso também é esperado.
5. **`conciliar`**: `sql/ops/consultas/01`. Para cada dia do mês publicado no
   streaming, compara os focos do arquivo oficial com os da Silver de
   streaming e grava `conciliacao_streaming` em `ops_saude`.

Os SQL das camadas Bronze e Silver são os do repositório, sem alteração. O
retreino do modelo fica fora (primeiro corte do plano).
"""

import datetime as dt

from airflow.providers.google.cloud.sensors.gcs import GCSObjectExistenceSensor

from comum import argumentos, bigquery, config, padroes, sql
from comum.compat import DAG, AirflowException, Param, get_current_context, task
from comum.operadores import ExecutarJob

# =============================================================================
# Constantes
# =============================================================================
# Situações aceitas nas conferências (o resto falha a tarefa)
ACEITAS_BRONZE = {"ok"}
ACEITAS_SILVER = {
    "ok",
    "mês sem focos na Silver",  # Meses a partir do DATA_CORTE: ficam só na Bronze
    "com descartes: ver o resumo de 01_silver_focos_historico.sql",  # Descartes de limpeza, como no T2
    "diferente",  # Colunas de inferência que a Frente A acrescenta à Silver de streaming
}
INTERVALO_ARQUIVO_S = 600
ESPERA_ARQUIVO_S = 6 * 3600
# =============================================================================

with DAG(
    dag_id="focos_reprocessamento_batch",
    schedule="0 12 5 * *",
    start_date=padroes.INICIO,
    catchup=False,
    max_active_runs=1,
    default_args=padroes.argumentos(tentativas=2, espera_min=10),
    tags=padroes.tags("batch", "qualidade"),
    doc_md=__doc__,
    params={
        "mes": Param("", type="string", description="Mês a reprocessar (AAAA-MM). Vazio = último mês fechado"),
    },
) as dag:

    @task(multiple_outputs=True)
    def definir_mes() -> dict:
        mes = argumentos.mes_alvo(get_current_context()["params"].get("mes"), argumentos.hoje_utc())
        return {
            "mes": mes.isoformat(),
            "objeto": config.objeto_mensal(mes),
            "args_download": argumentos.download_mensal(mes),
        }

    @task
    def rodar_sql(arquivo: str) -> int | None:
        return bigquery.executar(arquivo)

    @task
    def checar(arquivo: str, aceitas: list[str]) -> list[dict]:
        """Roda uma conferência sem mudar o arquivo e falha se alguma situação não for aceita."""
        linhas = bigquery.consultar_texto(sql.envolver_conferencia(sql.renderizar(arquivo)))
        for linha in linhas:
            print(linha)
        problemas = [linha for linha in linhas if linha.get("situacao") not in set(aceitas)]
        if problemas:
            raise AirflowException(f"{arquivo}: {len(problemas)} linha(s) com problema: {problemas[:5]}")
        return [{k: str(v) for k, v in linha.items()} for linha in linhas]

    @task
    def conciliar(mes: str) -> None:
        bigquery.executar(
            "sql/ops/consultas/01_conciliacao_streaming.sql",
            {"mes": dt.date.fromisoformat(mes), "dag_run_id": get_current_context()["run_id"]},
        )

    alvo = definir_mes()
    baixar_mes = ExecutarJob(task_id="baixar_mes", job_name=config.valor("JOB_DOWNLOAD"), argumentos=alvo["args_download"])
    esperar_arquivo = GCSObjectExistenceSensor(
        task_id="esperar_arquivo",
        bucket=config.valor("BUCKET"),
        object=alvo["objeto"],
        mode="reschedule",
        poke_interval=INTERVALO_ARQUIVO_S,
        timeout=ESPERA_ARQUIVO_S,
    )

    tabelas_externas = rodar_sql.override(task_id="tabelas_externas")("sql/bronze/01_external_tables.sql")
    carregar_bronze = rodar_sql.override(task_id="carregar_bronze")("sql/bronze/02_bronze_focos_mensal.sql")
    checar_bronze = checar.override(task_id="checar_bronze")("sql/bronze/03_check_bronze.sql", sorted(ACEITAS_BRONZE))
    carregar_silver = rodar_sql.override(task_id="carregar_silver")("sql/silver/01_silver_focos_historico.sql")
    checar_silver = checar.override(task_id="checar_silver")("sql/silver/03_check_silver.sql", sorted(ACEITAS_SILVER))

    (
        baixar_mes
        >> esperar_arquivo
        >> tabelas_externas
        >> carregar_bronze
        >> checar_bronze
        >> carregar_silver
        >> checar_silver
        >> conciliar(alvo["mes"])
    )
