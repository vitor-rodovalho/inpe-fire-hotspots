"""Testes da chamada à API em lotes, sem rede: a sessão HTTP é um dublê."""

import datetime as dt

import pytest
import requests

from focos_stream import inference as i

INSTANTE = dt.datetime(2026, 11, 29, 12, 0, 0, tzinfo=dt.timezone.utc)
INSTANTE_BQ = "2026-11-29 12:00:00.000000 UTC"

FOCOS = [
    {
        "id": "a",
        "satelite": "NOAA-20",
        "data_hora_gmt": "2026-10-14 18:42:00.000000 UTC",
        "lat": -9.51,
        "lon": -56.2,
        "bioma": "Amazônia",
        "numero_dias_sem_chuva": 21.0,
        "precipitacao": 0.0,
        "risco_fogo": 0.97,
        "frp": 80.0,
        "estado": "MATO GROSSO",
    },
    {"id": "b", "satelite": "SATELITE-X", "data_hora_gmt": "2026-10-14 18:40:00.000000 UTC", "lat": -9.5, "lon": -56.2},
]

RESPOSTA_OK = {
    "versao_modelo": "foco_intenso_v1",
    "itens": [
        {"id": "a", "status": "ok", "probabilidade_intenso": 0.81, "intenso": True},
        {
            "id": "b",
            "status": "satelite_desconhecido",
            "probabilidade_intenso": None,
            "intenso": None,
            "erro": "Satélite fora da tabela satelites",
        },
    ],
}


class RespostaFalsa:
    def __init__(self, status_code, corpo=None) -> None:
        self.status_code = status_code
        self._corpo = corpo

    def json(self):
        if isinstance(self._corpo, Exception):
            raise self._corpo
        return self._corpo


class SessaoFalsa:
    """Devolve (ou levanta) os resultados na ordem dada e guarda cada chamada."""

    def __init__(self, *resultados) -> None:
        self._resultados = list(resultados)
        self.chamadas = []

    def post(self, url, json=None, headers=None, timeout=None):
        self.chamadas.append({"url": url, "json": json, "headers": headers, "timeout": timeout})
        resultado = self._resultados.pop(0)
        if isinstance(resultado, Exception):
            raise resultado
        return resultado


class RelogioFalso:
    """Avança 100 ms a cada leitura, para a latência ser previsível."""

    def __init__(self) -> None:
        self._agora = 0.0

    def __call__(self) -> float:
        self._agora += 0.1
        return self._agora


def cliente(sessao, tentativas=3) -> tuple[i.ClienteApi, list[float]]:
    esperas = []
    api = i.ClienteApi(
        "https://api.exemplo/",
        "token-de-teste",
        timeout_s=10,
        tentativas=tentativas,
        sessao=sessao,
        dormir=esperas.append,
        relogio=RelogioFalso(),
    )
    return api, esperas


def inferir(api) -> tuple[list[dict], i.ResultadoChamada]:
    return api.inferir(FOCOS, agora=lambda: INSTANTE)


def test_envia_um_lote_so_com_os_campos_da_api() -> None:
    sessao = SessaoFalsa(RespostaFalsa(200, RESPOSTA_OK))
    api, _ = cliente(sessao)
    inferir(api)

    assert len(sessao.chamadas) == 1
    chamada = sessao.chamadas[0]
    assert chamada["url"] == "https://api.exemplo/predict/lote"
    assert chamada["headers"] == {"Authorization": "Bearer token-de-teste"}
    assert chamada["timeout"] == 10
    enviados = chamada["json"]["focos"]
    assert [foco["id"] for foco in enviados] == ["a", "b"]
    assert set(enviados[0]) == set(i.CAMPOS_ENTRADA_API)  # Sem frp, estado etc.
    assert enviados[1]["bioma"] is None  # Campo ausente vai como nulo


def test_anexa_a_previsao_a_cada_foco() -> None:
    api, _ = cliente(SessaoFalsa(RespostaFalsa(200, RESPOSTA_OK)))
    linhas, resultado = inferir(api)

    assert resultado.tentativas == 1
    assert resultado.motivo_falha is None
    assert linhas[0]["frp"] == 80.0  # O foco segue inteiro para a Silver
    assert {coluna: linhas[0][coluna] for coluna in (i.COLUNA_PROBABILIDADE, i.COLUNA_PREVISTO, i.COLUNA_STATUS)} == {
        i.COLUNA_PROBABILIDADE: 0.81,
        i.COLUNA_PREVISTO: True,
        i.COLUNA_STATUS: "ok",
    }
    assert linhas[0][i.COLUNA_VERSAO] == "foco_intenso_v1"
    assert linhas[0][i.COLUNA_INFERIDO_EM] == INSTANTE_BQ
    assert linhas[0][i.COLUNA_LATENCIA] == 100.0
    assert linhas[1][i.COLUNA_STATUS] == "satelite_desconhecido"
    assert linhas[1][i.COLUNA_PROBABILIDADE] is None
    assert linhas[1][i.COLUNA_PREVISTO] is None


@pytest.mark.parametrize(
    "falha",
    [RespostaFalsa(503), RespostaFalsa(429), requests.Timeout(), requests.ConnectionError()],
    ids=["503", "429", "timeout", "conexao"],
)
def test_falha_transitoria_tenta_de_novo_e_recupera(falha) -> None:
    sessao = SessaoFalsa(falha, RespostaFalsa(200, RESPOSTA_OK))
    api, esperas = cliente(sessao)
    linhas, resultado = inferir(api)

    assert len(sessao.chamadas) == 2
    assert esperas == [1.0]
    assert resultado.tentativas == 2
    assert linhas[0][i.COLUNA_STATUS] == "ok"


def test_esgota_as_tentativas_e_marca_falha_api_sem_perder_focos() -> None:
    sessao = SessaoFalsa(requests.Timeout(), requests.Timeout(), requests.Timeout())
    api, esperas = cliente(sessao)
    linhas, resultado = inferir(api)

    assert len(sessao.chamadas) == 3
    assert esperas == [1.0, 2.0]  # Espera exponencial
    assert resultado.resposta is None
    assert resultado.motivo_falha == "timeout"
    assert [linha["id"] for linha in linhas] == ["a", "b"]
    assert all(linha[i.COLUNA_STATUS] == i.STATUS_FALHA_API for linha in linhas)
    assert all(linha[i.COLUNA_PROBABILIDADE] is None for linha in linhas)
    assert all(linha[i.COLUNA_INFERIDO_EM] == INSTANTE_BQ for linha in linhas)


@pytest.mark.parametrize("status_http", [401, 422])
def test_erro_do_cliente_nao_tenta_de_novo(status_http) -> None:
    sessao = SessaoFalsa(RespostaFalsa(status_http, {"detail": "x"}))
    api, esperas = cliente(sessao)
    linhas, resultado = inferir(api)

    assert len(sessao.chamadas) == 1
    assert esperas == []
    assert resultado.motivo_falha == f"http_{status_http}"
    assert all(linha[i.COLUNA_STATUS] == i.STATUS_FALHA_API for linha in linhas)


def test_resposta_que_nao_e_json_vira_falha_api() -> None:
    sessao = SessaoFalsa(RespostaFalsa(200, ValueError("não é JSON")))
    api, esperas = cliente(sessao)
    linhas, resultado = inferir(api)

    assert len(sessao.chamadas) == 1
    assert resultado.motivo_falha == "resposta_nao_json"
    assert all(linha[i.COLUNA_STATUS] == i.STATUS_FALHA_API for linha in linhas)


@pytest.mark.parametrize(
    "itens",
    [
        [RESPOSTA_OK["itens"][0]],  # Faltou o item do foco b
        [RESPOSTA_OK["itens"][0], {**RESPOSTA_OK["itens"][1], "id": "outro"}],  # id trocado
        [RESPOSTA_OK["itens"][0], {"id": "b", "status": "status_novo"}],  # status fora do contrato
    ],
    ids=["item_faltando", "id_trocado", "status_desconhecido"],
)
def test_item_fora_do_contrato_vira_falha_api_so_para_aquele_foco(itens) -> None:
    resposta = {"versao_modelo": "foco_intenso_v1", "itens": itens}
    linhas = i.anexar_resposta(FOCOS, resposta, INSTANTE, 50.0)

    assert linhas[0][i.COLUNA_STATUS] == "ok"
    assert linhas[1][i.COLUNA_STATUS] == i.STATUS_FALHA_API
    assert linhas[1][i.COLUNA_VERSAO] is None


def test_probabilidade_so_e_gravada_quando_o_status_e_ok() -> None:
    resposta = {
        "versao_modelo": "v",
        "itens": [
            {"id": "a", "status": "entrada_invalida", "probabilidade_intenso": 0.5, "intenso": False},
            {"id": "b", "status": "ok", "probabilidade_intenso": 0.2, "intenso": False},
        ],
    }
    linhas = i.anexar_resposta(FOCOS, resposta, INSTANTE, 50.0)

    assert linhas[0][i.COLUNA_PROBABILIDADE] is None
    assert linhas[0][i.COLUNA_PREVISTO] is None
    assert linhas[1][i.COLUNA_PREVISTO] is False


def test_tentativas_precisa_ser_positivo() -> None:
    with pytest.raises(ValueError):
        i.ClienteApi("https://api.exemplo", "t", timeout_s=1, tentativas=0)
