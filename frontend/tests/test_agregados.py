import pandas as pd
import pytest

from painel import agregados


def test_por_estado_soma_as_janelas_e_ordena_pelos_focos(janelas):
    estados = agregados.por_estado(janelas)
    assert list(estados["estado"]) == ["PARÁ", "MATO GROSSO"]
    para = estados.iloc[0]
    assert para["qtd_focos"] == 180
    assert para["qtd_intensos_reais"] == 12


def test_por_estado_pondera_a_probabilidade_pelos_focos_com_previsao(janelas):
    estados = agregados.por_estado(janelas).set_index("estado")
    # PARÁ: janela com 98 focos a 0,45 e janela sem previsão; a média é a da primeira, não 0,225
    assert estados.loc["PARÁ", "prob_media"] == pytest.approx(0.45)


def test_por_estado_sem_previsao_fica_nulo():
    janelas = pd.DataFrame({
        "estado": ["ACRE"], "qtd_focos": [5], "qtd_com_previsao": [0], "qtd_previstos_intensos": [0],
        "prob_media": [None], "qtd_com_frp": [5], "qtd_intensos_reais": [1], "qtd_previstos_intensos_avaliacao": [0],
    })
    assert pd.isna(agregados.por_estado(janelas).loc[0, "prob_media"])


def test_totais_focos_vem_das_colunas_da_janela_e_nao_das_linhas(focos_recentes):
    cortado = focos_recentes.assign(total_focos=90_000, total_reinferencia=500)
    totais = agregados.totais_focos(cortado)
    assert totais["focos"] == 90_000
    assert totais["reinferencia"] == 500


def test_totais_focos_sem_linhas_da_zero(focos_recentes):
    assert agregados.totais_focos(focos_recentes.iloc[0:0]) == {
        "focos": 0, "com_previsao": 0, "previstos_intensos": 0, "reinferencia": 0
    }


def test_totais_refazem_as_contas_pelas_contagens(monitoramento):
    totais = agregados.totais_monitoramento(monitoramento)
    # Acertos de intensos: 0,25 x 20 + 0,2 x 60 = 17
    assert totais["precisao"] == pytest.approx(17 / 80)
    assert totais["recall"] == pytest.approx(17 / 40)
    assert totais["acuracia"] == pytest.approx((0.7 * 100 + 0.6 * 300) / 400)


def test_totais_sem_previstos_nem_intensos(monitoramento):
    vazio = monitoramento.assign(qtd_previstos_intensos=0, qtd_intensos=0, precisao=None, recall=None)
    totais = agregados.totais_monitoramento(vazio)
    assert totais["precisao"] is None and totais["recall"] is None
