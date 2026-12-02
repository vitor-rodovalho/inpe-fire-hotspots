"""Consultas e gravações no BigQuery a partir dos .sql do repositório.

O cliente vem do BigQueryHook do provider do Google (conexão
google_cloud_default, com a conta de serviço da VM). Os valores de execução
vão como parâmetros de consulta (@dia), com o tipo deduzido do valor Python.

Gravação de linhas (ops_saude, tabela de passagem da reinferência) é por load
job, não por inserção em streaming: as linhas não ficam no buffer de
streaming, que bloquearia DML depois.
"""

import datetime as dt
import logging

from comum import config, sql

log = logging.getLogger(__name__)

# =============================================================================
# Esquemas das tabelas gravadas por load job (iguais aos de sql/ops/)
# =============================================================================
ESQUEMA_OPS_SAUDE = [
    ("verificacao", "STRING", "REQUIRED"),
    ("status", "STRING", "REQUIRED"),
    ("valor", "FLOAT64", "NULLABLE"),
    ("detalhe", "STRING", "NULLABLE"),
    ("dag_run_id", "STRING", "NULLABLE"),
    ("verificado_em", "TIMESTAMP", "REQUIRED"),
]
ESQUEMA_INFERENCIAS = [
    ("id", "STRING", "REQUIRED"),
    ("data_deteccao", "DATE", "REQUIRED"),
    ("probabilidade_intenso", "FLOAT64", "NULLABLE"),
    ("previsto_intenso", "BOOL", "NULLABLE"),
    ("versao_modelo", "STRING", "NULLABLE"),
    ("reprocessado_em", "TIMESTAMP", "REQUIRED"),
    ("status_inferencia", "STRING", "NULLABLE"),
]
# =============================================================================


def cliente():
    from airflow.providers.google.cloud.hooks.bigquery import BigQueryHook

    regiao = config.valor("REGIAO")
    return BigQueryHook(use_legacy_sql=False, location=regiao).get_client(
        project_id=config.valor("PROJECT_ID"), location=regiao
    )


def parametro(nome: str, valor):
    """Parâmetro de consulta com o tipo do valor Python (bool antes de int: bool é int)."""
    from google.cloud import bigquery

    if isinstance(valor, list):
        tipo = _tipo(valor[0]) if valor else "DATE"
        return bigquery.ArrayQueryParameter(nome, tipo, valor)
    return bigquery.ScalarQueryParameter(nome, _tipo(valor), valor)


def _tipo(valor) -> str:
    if isinstance(valor, bool):
        return "BOOL"
    if isinstance(valor, int):
        return "INT64"
    if isinstance(valor, float):
        return "FLOAT64"
    if isinstance(valor, dt.datetime):
        return "TIMESTAMP"
    if isinstance(valor, dt.date):
        return "DATE"
    return "STRING"


def _rodar(arquivo: str, parametros: dict | None, teste: bool):
    from google.cloud import bigquery

    consulta = sql.renderizar(arquivo, teste)
    opcoes = bigquery.QueryJobConfig(
        query_parameters=[parametro(nome, valor) for nome, valor in (parametros or {}).items()]
    )
    job = cliente().query(consulta, job_config=opcoes)
    resultado = job.result()
    log.info("%s: job %s, %s bytes", arquivo, job.job_id, job.total_bytes_processed)
    return job, resultado


def consultar(arquivo: str, parametros: dict | None = None, teste: bool = False) -> list[dict]:
    """Roda um .sql e devolve as linhas do último SELECT como dicionários."""
    _, resultado = _rodar(arquivo, parametros, teste)
    return [dict(linha.items()) for linha in resultado]


def consultar_em_blocos(arquivo: str, parametros: dict | None = None, teste: bool = False, tamanho: int = 50_000):
    """Como consultar, mas devolve as linhas em blocos: a memória fica limitada a um bloco."""
    _, resultado = _rodar(arquivo, parametros, teste)
    bloco: list[dict] = []
    for linha in resultado:
        bloco.append(dict(linha.items()))
        if len(bloco) >= tamanho:
            yield bloco
            bloco = []
    if bloco:
        yield bloco


def executar(arquivo: str, parametros: dict | None = None, teste: bool = False) -> int | None:
    """Roda um .sql de DML ou DDL; devolve as linhas afetadas, quando houver."""
    job, _ = _rodar(arquivo, parametros, teste)
    return job.num_dml_affected_rows


def consultar_texto(texto_sql: str, teste: bool = False) -> list[dict]:
    """Roda um SQL montado na hora (já com os marcadores trocados por sql.renderizar_texto)."""
    resultado = cliente().query(texto_sql).result()
    return [dict(linha.items()) for linha in resultado]


def carregar_linhas(tabela: str, linhas: list[dict], esquema: list[tuple], substituir: bool, teste: bool = False) -> int:
    """Grava linhas por load job. substituir=True recria o conteúdo; False acrescenta."""
    from google.cloud import bigquery

    if not linhas:
        return 0
    destino = f"{config.valor('PROJECT_ID')}.{config.dataset(teste)}.{tabela}"
    opcoes = bigquery.LoadJobConfig(
        schema=[bigquery.SchemaField(nome, tipo, mode=modo) for nome, tipo, modo in esquema],
        write_disposition="WRITE_TRUNCATE" if substituir else "WRITE_APPEND",
        source_format=bigquery.SourceFormat.NEWLINE_DELIMITED_JSON,
    )
    job = cliente().load_table_from_json(linhas, destino, job_config=opcoes)
    job.result()
    log.info("%d linhas gravadas em %s (job %s)", len(linhas), destino, job.job_id)
    return len(linhas)


def colunas_inferencia_existem(teste: bool = False) -> bool:
    """A Frente A já criou as 6 colunas de inferência na Silver (sql/streaming/04)?"""
    return consultar("sql/ops/consultas/10_colunas_inferencia.sql", teste=teste)[0]["colunas"] == 6
