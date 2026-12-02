import math

import pytest

from painel import cores


def test_extremos_e_meio_da_escala_sao_as_cores_da_escala():
    for probabilidade, cor in cores.ESCALA_PROBABILIDADE:
        assert cores.cor_probabilidade(probabilidade) == [*cor, cores.OPACIDADE]


def test_interpola_entre_dois_pontos_da_escala():
    (_, baixa), (_, meio) = cores.ESCALA_PROBABILIDADE[:2]
    esperado = [round((a + b) / 2) for a, b in zip(baixa, meio)]
    assert cores.cor_probabilidade(0.25)[:3] == esperado


@pytest.mark.parametrize("probabilidade", [None, math.nan, -0.1, 1.5])
def test_sem_previsao_ou_fora_da_faixa_fica_cinza(probabilidade):
    assert cores.cor_probabilidade(probabilidade) == [*cores.COR_SEM_PREVISAO, cores.OPACIDADE]


def test_cor_hex():
    assert cores.cor_hex([189, 0, 38, 200]) == "#bd0026"


def test_status_desconhecido_tem_cor_neutra():
    assert cores.cor_status("falha") == cores.COR_STATUS["falha"]
    assert cores.cor_status(None) == cores.COR_STATUS_DESCONHECIDO
