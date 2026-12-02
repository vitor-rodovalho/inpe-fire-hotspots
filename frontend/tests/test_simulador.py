import datetime as dt

import pytest
import requests

from painel import config, simulador

URL = "https://api.exemplo"
FOCO = simulador.montar_foco("NOAA-20", dt.datetime(2026, 10, 14, 17, 42), -9.51, -56.2, "Amazônia", 21.0, 0.0, 0.97)


class Resposta:
    def __init__(self, status_code: int, corpo: dict | None = None):
        self.status_code = status_code
        self._corpo = corpo or {}
        self.text = str(self._corpo)

    def json(self) -> dict:
        return self._corpo


class SessaoFalsa:
    """Devolve as respostas da lista, uma por chamada; uma exceção na lista é levantada."""

    def __init__(self, respostas: list):
        self.respostas = list(respostas)
        self.chamadas = []

    def post(self, url, json, headers, timeout):
        self.chamadas.append({"url": url, "json": json, "headers": headers, "timeout": timeout})
        resposta = self.respostas.pop(0)
        if isinstance(resposta, Exception):
            raise resposta
        return resposta


def chamar(respostas: list, esperas: list | None = None):
    sessao = SessaoFalsa(respostas)
    esperas = [] if esperas is None else esperas
    resultado = simulador.prever(FOCO, url=URL, token="segredo", tentativas=3, sessao=sessao, esperar=esperas.append)
    return resultado, sessao


def test_montar_foco_usa_o_formato_do_contrato():
    assert FOCO == {
        "satelite": "NOAA-20", "data_hora_gmt": "2026-10-14T17:42:00Z", "lat": -9.51, "lon": -56.2,
        "bioma": "Amazônia", "numero_dias_sem_chuva": 21.0, "precipitacao": 0.0, "risco_fogo": 0.97,
    }
    assert "frp" not in FOCO


def test_bioma_vazio_vira_nulo():
    foco = simulador.montar_foco("NOAA-20", dt.datetime(2026, 10, 14), -9.5, -56.2, "", None, None, None)
    assert foco["bioma"] is None


def test_sucesso_manda_token_e_timeout_maior_na_primeira_tentativa():
    corpo = {"probabilidade_intenso": 0.81, "intenso": True, "versao_modelo": "foco_intenso_v1"}
    (resposta, ms), sessao = chamar([Resposta(200, corpo)])
    assert resposta == corpo and ms >= 0
    chamada = sessao.chamadas[0]
    assert chamada["url"] == f"{URL}/predict"
    assert chamada["headers"]["Authorization"] == "Bearer segredo"
    assert chamada["timeout"] == config.API_TIMEOUT_PRIMEIRA_S


def test_repete_em_503_e_timeout_com_espera_exponencial():
    esperas = []
    (resposta, _), sessao = chamar(
        [Resposta(503), requests.Timeout("lento"), Resposta(200, {"probabilidade_intenso": 0.1, "intenso": False})],
        esperas,
    )
    assert resposta["intenso"] is False
    assert len(sessao.chamadas) == 3
    assert esperas == [simulador.ESPERA_BASE_S, simulador.ESPERA_BASE_S * 2]
    assert sessao.chamadas[1]["timeout"] == config.API_TIMEOUT_S


@pytest.mark.parametrize("status, trecho", [(401, "token"), (422, "Satélite fora"), (400, "inesperada")])
def test_erro_do_cliente_nao_e_repetido(status, trecho):
    with pytest.raises(simulador.ErroApi, match=trecho):
        chamar([Resposta(status, {"detail": "Satélite fora da tabela satelites"})])


def test_422_de_validacao_junta_as_mensagens():
    corpo = {"detail": [{"msg": "risco_fogo fora de 0 a 1"}, {"msg": "lat fora do Brasil"}]}
    with pytest.raises(simulador.ErroApi, match="risco_fogo fora de 0 a 1; lat fora do Brasil"):
        chamar([Resposta(422, corpo)])


def test_desiste_depois_das_tentativas():
    with pytest.raises(simulador.ErroApi, match="3 tentativas.*HTTP 500"):
        chamar([requests.ConnectionError("recusada"), Resposta(429), Resposta(500)])


def test_sem_url_ou_token_avisa_sem_chamar():
    sessao = SessaoFalsa([])
    with pytest.raises(simulador.ErroApi, match="sem API configurada"):
        simulador.prever(FOCO, url="", token="x", sessao=sessao)
    assert sessao.chamadas == []
