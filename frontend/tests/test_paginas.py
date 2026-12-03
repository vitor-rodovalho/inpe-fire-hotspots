"""Cada página roda do começo ao fim com linhas falsas no lugar do BigQuery.

As funções carregar_* de painel.consultas são trocadas por versões que
devolvem os DataFrames de conftest.py; o AppTest do Streamlit roda a página no
mesmo processo, então a troca vale dentro dela.
"""

from pathlib import Path

import pytest
from google.api_core import exceptions as erros_google
from streamlit.testing.v1 import AppTest

from painel import consultas

PAGINAS = Path(__file__).resolve().parents[1] / "paginas"
TEMPO_LIMITE_S = 30


@pytest.fixture
def bigquery_falso(monkeypatch, focos_recentes, janelas, monitoramento, desempenho, saude_atual, saude_historico):
    dias = (janelas["data_deteccao"].min(), janelas["data_deteccao"].max())
    respostas = {
        "carregar_focos_recentes": focos_recentes,
        "carregar_dias_recentes": dias,
        "carregar_janelas": janelas,
        "carregar_monitoramento": monitoramento,
        "carregar_desempenho": desempenho,
        "carregar_saude_atual": saude_atual,
        "carregar_saude_historico": saude_historico,
    }
    for nome, resposta in respostas.items():
        monkeypatch.setattr(consultas, nome, lambda *_, r=resposta: r)
    return respostas


def rodar(pagina: str) -> AppTest:
    app = AppTest.from_file(str(PAGINAS / pagina), default_timeout=TEMPO_LIMITE_S)
    return app.run()


@pytest.mark.parametrize("pagina", ["mapa.py", "estados.py", "modelo.py", "saude.py", "simulador.py"])
def test_pagina_roda_sem_erro(bigquery_falso, pagina):
    app = rodar(pagina)
    assert not app.exception, app.exception
    assert app.title, "a página não mostrou o título"


def test_mapa_mostra_as_metricas_dos_focos(bigquery_falso):
    app = rodar("mapa.py")
    valores = {m.label: m.value for m in app.metric}
    assert valores["Focos recebidos"] == "3"
    assert valores["Recuperados pela reinferência"] == "1"


def test_mapa_conta_a_janela_inteira_e_nao_o_limite_de_pontos(monkeypatch, bigquery_falso, focos_recentes):
    # A janela tem 90 mil focos, mas só 3 vieram para o mapa (o LIMIT da consulta)
    cortado = focos_recentes.assign(
        total_focos=90_000, total_com_previsao=81_000, total_previstos_intensos=30_000, total_reinferencia=500
    )
    monkeypatch.setattr(consultas, "carregar_focos_recentes", lambda *_: cortado)
    app = rodar("mapa.py")
    valores = {m.label: m.value for m in app.metric}
    assert valores["Focos recebidos"] == "90.000"
    assert valores["Com previsão"] == "90,0%"
    assert valores["Previstos intensos"] == "30.000"
    assert valores["Recuperados pela reinferência"] == "500"
    assert any("os 3 mais recentes de 90.000" in c.value for c in app.caption)


def test_mapa_sem_focos_avisa(monkeypatch, bigquery_falso, focos_recentes):
    monkeypatch.setattr(consultas, "carregar_focos_recentes", lambda *_: focos_recentes.iloc[0:0])
    app = rodar("mapa.py")
    assert not app.exception
    assert any("Nenhum foco chegou" in i.value for i in app.info)


def test_view_inexistente_mostra_erro_sem_derrubar_a_pagina(monkeypatch, bigquery_falso):
    def falhar(*_):
        raise erros_google.NotFound("Not found: Table focos.vw_saude_atual")

    monkeypatch.setattr(consultas, "carregar_saude_atual", falhar)
    app = rodar("saude.py")
    assert not app.exception
    assert any("view não existe" in e.value for e in app.error)
    assert app.subheader[0].value == "Últimas 24 horas"   # O histórico ainda aparece


def test_saude_mostra_falha(bigquery_falso):
    app = rodar("saude.py")
    assert any("em falha agora" in e.value for e in app.error)


def test_saude_mostra_unidades_e_conciliacao(bigquery_falso):
    app = rodar("saude.py")
    textos = [m.value for m in app.markdown]
    assert "140 ms" in textos
    assert "25.000 mensagens" in textos
    assert any("HTTP 200, modelo foco_intenso_v1" in c.value for c in app.caption)
    assert any("pior dia 07/10: 99,0%" in c.value for c in app.caption)
    assert app.expander[0].label.startswith("Conciliação com o arquivo mensal: 2 dia(s)")
