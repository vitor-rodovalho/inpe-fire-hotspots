"""Consultas do painel ao BigQuery. O painel só lê as views de sql/gold/.

Cada consulta tem duas partes:
  - uma função sql_* pura, que devolve o SQL e os parâmetros (testada sem nuvem);
  - uma função carregar_*, que roda a consulta e guarda o resultado em cache
    pelo tempo de config.TTL_*, para que vários usuários e a atualização
    automática do mapa não repitam a mesma leitura.

Todas as consultas usam parâmetros (@nome), nunca texto do usuário colado no
SQL, e têm o teto de bytes config.LIMITE_BYTES_CONSULTA. As views já trazem o
filtro de partição das tabelas (data_deteccao, DATE(verificado_em)).
"""

import datetime as dt

import pandas as pd
import streamlit as st
from google.cloud import bigquery

from painel import config

Parametro = bigquery.ScalarQueryParameter


# -----------------------------------------------------------------------------
# SQL (funções puras)
# -----------------------------------------------------------------------------
def sql_focos_recentes(horas: int, limite: int) -> tuple[str, list[Parametro]]:
    """Os focos mais recentes, até o limite de pontos do mapa, com os totais da janela em cada linha.

    As funções com OVER () rodam antes do LIMIT, então os total_* contam todos os
    focos que chegaram nas últimas horas, e não só os que cabem no mapa. Usam as
    mesmas colunas da consulta, então o custo não muda.
    """
    sql = f"""
        SELECT
          lat, lon, estado, municipio, satelite, bioma, frp,
          data_hora_gmt, ingerido_em, status_inferencia,
          probabilidade_intenso, previsto_intenso, fonte_previsao,
          COUNT(*) OVER () AS total_focos,
          COUNTIF(probabilidade_intenso IS NOT NULL) OVER () AS total_com_previsao,
          COUNTIF(previsto_intenso) OVER () AS total_previstos_intensos,
          COUNTIF(fonte_previsao = 'reinferencia') OVER () AS total_reinferencia
        FROM {config.tabela("vw_painel_focos_recentes")}
        WHERE ingerido_em >= TIMESTAMP_SUB(CURRENT_TIMESTAMP(), INTERVAL @horas HOUR)
        ORDER BY ingerido_em DESC
        LIMIT @limite"""
    return sql, [Parametro("horas", "INT64", horas), Parametro("limite", "INT64", limite)]


def sql_dias_recentes() -> tuple[str, list[Parametro]]:
    """Primeiro e último dia de detecção dos focos que chegaram nas últimas 24 h."""
    sql = f"""
        SELECT MIN(data_deteccao) AS primeiro_dia, MAX(data_deteccao) AS ultimo_dia
        FROM {config.tabela("vw_painel_focos_recentes")}"""
    return sql, []


def sql_janelas(primeiro_dia: dt.date, ultimo_dia: dt.date) -> tuple[str, list[Parametro]]:
    sql = f"""
        SELECT *
        FROM {config.tabela("vw_previsoes_janela")}
        WHERE data_deteccao BETWEEN @primeiro_dia AND @ultimo_dia
        ORDER BY inicio_janela, estado"""
    return sql, [Parametro("primeiro_dia", "DATE", primeiro_dia), Parametro("ultimo_dia", "DATE", ultimo_dia)]


def sql_monitoramento() -> tuple[str, list[Parametro]]:
    sql = f"""
        SELECT *
        FROM {config.tabela("vw_monitoramento")}
        ORDER BY hora_ingestao"""
    return sql, []


def sql_desempenho(horas: int) -> tuple[str, list[Parametro]]:
    sql = f"""
        SELECT *
        FROM {config.tabela("vw_desempenho_inferencia")}
        WHERE minuto >= TIMESTAMP_SUB(CURRENT_TIMESTAMP(), INTERVAL @horas HOUR)
        ORDER BY minuto"""
    return sql, [Parametro("horas", "INT64", horas)]


def sql_saude_atual() -> tuple[str, list[Parametro]]:
    sql = f"""
        SELECT *
        FROM {config.tabela("vw_saude_atual")}
        ORDER BY verificacao"""
    return sql, []


def sql_saude_historico() -> tuple[str, list[Parametro]]:
    sql = f"""
        SELECT verificacao, status, valor, detalhe, verificado_em
        FROM {config.tabela("vw_saude_historico")}
        ORDER BY verificado_em"""
    return sql, []


# -----------------------------------------------------------------------------
# Execução
# -----------------------------------------------------------------------------
@st.cache_resource(show_spinner=False)
def _cliente() -> bigquery.Client:
    """Um cliente por processo. No Cloud Run, usa a conta de serviço do painel."""
    return bigquery.Client(project=config.PROJECT_ID, location=config.REGIAO)


def consultar(sql: str, parametros: list[Parametro]) -> pd.DataFrame:
    configuracao = bigquery.QueryJobConfig(
        query_parameters=parametros,
        maximum_bytes_billed=config.LIMITE_BYTES_CONSULTA,
    )
    trabalho = _cliente().query(sql, job_config=configuracao)
    return trabalho.result().to_dataframe(create_bqstorage_client=False)


@st.cache_data(ttl=config.TTL_MAPA_S, show_spinner=False)
def carregar_focos_recentes(horas: int, limite: int = config.LIMITE_PONTOS_MAPA) -> pd.DataFrame:
    return consultar(*sql_focos_recentes(horas, limite))


@st.cache_data(ttl=config.TTL_AGREGADOS_S, show_spinner=False)
def carregar_dias_recentes() -> tuple[dt.date | None, dt.date | None]:
    linha = consultar(*sql_dias_recentes()).iloc[0]
    if pd.isna(linha["primeiro_dia"]):
        return None, None
    return linha["primeiro_dia"], linha["ultimo_dia"]


@st.cache_data(ttl=config.TTL_AGREGADOS_S, show_spinner=False)
def carregar_janelas(primeiro_dia: dt.date, ultimo_dia: dt.date) -> pd.DataFrame:
    return consultar(*sql_janelas(primeiro_dia, ultimo_dia))


@st.cache_data(ttl=config.TTL_AGREGADOS_S, show_spinner=False)
def carregar_monitoramento() -> pd.DataFrame:
    return consultar(*sql_monitoramento())


@st.cache_data(ttl=config.TTL_MAPA_S, show_spinner=False)
def carregar_desempenho(horas: int) -> pd.DataFrame:
    return consultar(*sql_desempenho(horas))


@st.cache_data(ttl=config.TTL_SAUDE_S, show_spinner=False)
def carregar_saude_atual() -> pd.DataFrame:
    return consultar(*sql_saude_atual())


@st.cache_data(ttl=config.TTL_SAUDE_S, show_spinner=False)
def carregar_saude_historico() -> pd.DataFrame:
    return consultar(*sql_saude_historico())
