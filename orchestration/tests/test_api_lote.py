"""Chamada ao /predict/lote com uma sessão falsa: sucesso, tentativas e erros."""

import datetime as dt

import pytest
import requests

from comum import api_lote


class Resposta:
    def __init__(self, status_code, corpo=None):
        self.status_code = status_code
        self._corpo = corpo or {}
        self.text = str(corpo)

    def json(self):
        return self._corpo


class SessaoFalsa:
    """Devolve as respostas (ou levanta as exceções) da lista, uma por chamada."""

    def __init__(self, respostas):
        self.respostas = list(respostas)
        self.chamadas = []

    def post(self, url, json, headers, timeout):
        self.chamadas.append({"url": url, "json": json, "headers": headers, "timeout": timeout})
        resposta = self.respostas.pop(0)
        if isinstance(resposta, Exception):
            raise resposta
        if callable(resposta):
            return resposta(json)
        return resposta


def resposta_ok(corpo_pedido):
    """Imita a API: um item por foco, na mesma ordem; satélite desconhecido sem previsão."""
    itens = []
    for foco in corpo_pedido["focos"]:
        if foco["satelite"] == "SATELITE-X":
            itens.append({"id": foco["id"], "status": "satelite_desconhecido", "probabilidade_intenso": None,
                          "intenso": None, "erro": "fora da tabela"})
        else:
            itens.append({"id": foco["id"], "status": "ok", "probabilidade_intenso": 0.8, "intenso": True, "erro": None})
    return Resposta(200, {"versao_modelo": "foco_intenso_v1", "itens": itens})


def foco(id_, satelite="GOES-19"):
    return {
        "id": id_, "data_deteccao": dt.date(2026, 10, 14), "satelite": satelite,
        "data_hora_gmt": dt.datetime(2026, 10, 14, 18, 40, tzinfo=dt.timezone.utc), "lat": -9.5, "lon": -56.2,
        "bioma": "Amazônia", "numero_dias_sem_chuva": None, "precipitacao": 0.0, "risco_fogo": 0.9, "frp": 12.0,
    }


def sem_espera(_segundos):
    pass


def test_item_leva_so_a_entrada_da_api_com_horario_no_formato_do_contrato():
    item = api_lote.montar_item(foco("a"))
    assert set(item) == set(api_lote.CAMPOS_ENTRADA)  # Sem frp: é o que o modelo estima
    assert item["data_hora_gmt"] == "2026-10-14T18:40:00Z"


def test_dividir_em_lotes():
    assert api_lote.dividir(list(range(5)), 2) == [[0, 1], [2, 3], [4]]
    with pytest.raises(ValueError):
        api_lote.dividir([1], 0)


def test_sucesso_na_primeira_tentativa_com_token():
    sessao = SessaoFalsa([resposta_ok])
    resposta = api_lote.chamar_lote(sessao, "https://api/", "segredo", [api_lote.montar_item(foco("a"))], 10, 3,
                                    dormir=sem_espera)
    assert resposta["itens"][0]["status"] == "ok"
    assert sessao.chamadas[0]["url"] == "https://api/predict/lote"
    assert sessao.chamadas[0]["headers"]["Authorization"] == "Bearer segredo"
    assert sessao.chamadas[0]["timeout"] == 10


@pytest.mark.parametrize(
    "falha",
    [requests.Timeout("lento"), requests.ConnectionError("caiu"), Resposta(500), Resposta(503), Resposta(429)],
)
def test_repete_em_timeout_429_e_5xx_com_espera_crescente(falha):
    esperas = []
    sessao = SessaoFalsa([falha, falha, resposta_ok])
    api_lote.chamar_lote(sessao, "u", "t", [api_lote.montar_item(foco("a"))], 10, 3, dormir=esperas.append)
    assert len(sessao.chamadas) == 3
    assert esperas == [1.0, 2.0]


def test_desiste_depois_das_tentativas():
    sessao = SessaoFalsa([Resposta(500)] * 3)
    with pytest.raises(api_lote.FalhaApi, match="3 tentativas"):
        api_lote.chamar_lote(sessao, "u", "t", [], 10, 3, dormir=sem_espera)


@pytest.mark.parametrize("codigo", [400, 401, 422])
def test_4xx_de_contrato_nao_e_repetido(codigo):
    sessao = SessaoFalsa([Resposta(codigo)])
    with pytest.raises(api_lote.FalhaApi, match=f"HTTP {codigo}"):
        api_lote.chamar_lote(sessao, "u", "t", [], 10, 3, dormir=sem_espera)
    assert len(sessao.chamadas) == 1


def test_resposta_fora_de_ordem_e_recusada():
    resposta = {"versao_modelo": "v", "itens": [{"id": "b", "status": "ok"}, {"id": "a", "status": "ok"}]}
    with pytest.raises(api_lote.FalhaApi, match="ordem"):
        api_lote.resultados_do_lote([foco("a"), foco("b")], resposta, dt.datetime.now(dt.timezone.utc))


def test_inferir_junta_resultados_e_guarda_satelite_desconhecido():
    linhas = [foco("a"), foco("b", "SATELITE-X"), foco("c")]
    resultados, resumo = api_lote.inferir(
        linhas, "u", "t", tamanho_lote=2, paralelo=2, timeout_s=10, tentativas=1,
        nova_sessao=lambda: SessaoFalsa([resposta_ok] * 5),
    )
    por_id = {r["id"]: r for r in resultados}
    assert por_id["a"]["probabilidade_intenso"] == 0.8 and por_id["a"]["previsto_intenso"] is True
    assert por_id["b"]["status_inferencia"] == "satelite_desconhecido"
    assert por_id["b"]["probabilidade_intenso"] is None
    assert por_id["a"]["data_deteccao"] == "2026-10-14"
    assert resumo["lotes"] == 2 and resumo["lotes_com_falha"] == 0
    assert resumo["por_status"] == {"ok": 2, "satelite_desconhecido": 1}


def test_lote_que_falha_nao_derruba_os_outros():
    # Uma linha de execução só: o primeiro lote (foco a) recebe 500, o segundo (foco b) passa
    linhas = [foco("a"), foco("b")]
    resultados, resumo = api_lote.inferir(
        linhas, "u", "t", tamanho_lote=1, paralelo=1, timeout_s=10, tentativas=1,
        nova_sessao=lambda: SessaoFalsa([Resposta(500), resposta_ok]),
    )
    assert [r["id"] for r in resultados] == ["b"]
    assert resumo["lotes_com_falha"] == 1 and resumo["focos_sem_resposta"] == 1
    assert "HTTP 500" in resumo["primeiro_erro"]
