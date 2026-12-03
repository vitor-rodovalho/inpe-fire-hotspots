"""Linhas falsas no formato de cada view, para testar as páginas sem BigQuery."""

import datetime as dt

import pandas as pd
import pytest

AGORA = pd.Timestamp("2026-12-02 12:00:00", tz="UTC")


@pytest.fixture
def focos_recentes() -> pd.DataFrame:
    return pd.DataFrame({
        "lat": [-9.5, -3.1, -15.2],
        "lon": [-56.2, -60.0, -47.9],
        "estado": ["MATO GROSSO", "AMAZONAS", None],
        "municipio": ["ALTA FLORESTA", "MANAUS", None],
        "satelite": ["NOAA-20", "GOES-19", "METOP-B"],
        "bioma": ["Amazônia", "Amazônia", None],
        "frp": [35.2, None, None],
        "data_hora_gmt": [AGORA - pd.Timedelta(days=50)] * 3,
        "ingerido_em": [AGORA - pd.Timedelta(minutes=m) for m in (1, 2, 3)],
        "status_inferencia": ["ok", "falha_api", None],
        "probabilidade_intenso": pd.array([0.81, 0.4, None], dtype="Float64"),
        "previsto_intenso": pd.array([True, False, None], dtype="boolean"),
        "fonte_previsao": ["dataflow", "reinferencia", "sem_previsao"],
        # Totais da janela inteira (OVER () na consulta); aqui, as 3 linhas são a janela toda
        "total_focos": [3] * 3,
        "total_com_previsao": [2] * 3,
        "total_previstos_intensos": [1] * 3,
        "total_reinferencia": [1] * 3,
    })


@pytest.fixture
def janelas() -> pd.DataFrame:
    inicio = pd.Timestamp("2026-10-08 18:00:00", tz="UTC")
    return pd.DataFrame({
        "data_deteccao": [dt.date(2026, 10, 8)] * 3,
        "inicio_janela": [inicio, inicio, inicio + pd.Timedelta(hours=1)],
        "fim_janela": [inicio + pd.Timedelta(hours=1)] * 2 + [inicio + pd.Timedelta(hours=2)],
        "estado": ["PARÁ", "MATO GROSSO", "PARÁ"],
        "qtd_focos": [100, 50, 80],
        "qtd_com_previsao": [98, 50, 0],
        "qtd_previstos_intensos": [40, 10, 0],
        "prob_media": [0.45, 0.30, None],
        "qtd_com_frp": [90, 48, 0],
        "qtd_intensos_reais": [12, 4, 0],
        "qtd_previstos_intensos_avaliacao": [35, 9, 0],
    })


@pytest.fixture
def monitoramento() -> pd.DataFrame:
    return pd.DataFrame({
        "hora_ingestao": [AGORA - pd.Timedelta(hours=h) for h in (2, 1)],
        "qtd_focos": [100, 300],
        "qtd_intensos": [10, 30],
        "qtd_previstos_intensos": [20, 60],
        "acuracia": [0.7, 0.6],
        "precisao": [0.25, 0.2],
        "recall": [0.5, 0.4],
        "prob_media": [0.38, 0.40],
        "qtd_reinferencia": [3, 0],
    })


@pytest.fixture
def desempenho() -> pd.DataFrame:
    return pd.DataFrame({
        "minuto": [AGORA - pd.Timedelta(minutes=m) for m in (2, 1)],
        "qtd_focos": [400, 600],
        "qtd_ok": [390, 560],
        "qtd_falha_api": [8, 36],
        "qtd_recusados_api": [2, 4],
        "taxa_falha_api": [0.02, 0.06],
        "latencia_ponta_s_p50": [11.0, 13.0],
        "latencia_ponta_s_p95": [19.0, 25.0],
        "latencia_api_ms_p50": [230.0, 260.0],
        "latencia_api_ms_p95": [380.0, 900.0],
    })


@pytest.fixture
def saude_atual() -> pd.DataFrame:
    # Valores e detalhes no formato da focos_saude (orchestration/dags/comum/regras_saude.py)
    conciliacao = (
        '{"mes":"2026-10-01","dias_publicados":2,"dias":['
        '{"dia":"2026-10-07","oficial":61000,"streaming":60400,"cobertura":0.9902},'
        '{"dia":"2026-10-08","oficial":59000,"streaming":58550,"cobertura":0.9924}]}'
    )
    return pd.DataFrame({
        "verificacao": ["api_health", "pubsub_fila", "taxa_falha_api", "conciliacao_streaming"],
        "status": ["ok", "alerta", "falha", "ok"],
        "valor": [140.0, 25000.0, None, 0.9913],
        "detalhe": [
            'HTTP 200 {"status":"ok","versao_modelo":"foco_intenso_v1"}',
            "25000 mensagens; a mais antiga espera há 1260 s",
            None,
            conciliacao,
        ],
        "dag_run_id": ["scheduled__x"] * 4,
        "verificado_em": [AGORA] * 4,
        "minutos_desde": [5, 5, 45, 600],
        "atrasada": [False, False, True, False],
    })


@pytest.fixture
def saude_historico(saude_atual) -> pd.DataFrame:
    return saude_atual[["verificacao", "status", "valor", "detalhe", "verificado_em"]]
