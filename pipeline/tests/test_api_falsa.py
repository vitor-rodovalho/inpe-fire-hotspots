"""Testes do dublê da API: ele precisa seguir o contrato de /predict/lote para servir de teste."""

import json
import threading
import urllib.error
import urllib.request

import pytest

import api_falsa as f
from focos_stream import inference

SATELITES = {"GOES-19", "NOAA-20"}
FOCO = {
    "id": "a",
    "satelite": "GOES-19",
    "data_hora_gmt": "2026-10-14 18:42:00.000000 UTC",
    "lat": -9.51,
    "lon": -56.2,
    "bioma": "Amazônia",
    "risco_fogo": 0.97,
}


@pytest.fixture
def servidor():
    """Dublê rodando numa porta livre, numa thread, durante o teste."""
    servidor = f.ServidorApiFalsa(0, "tk", SATELITES)
    thread = threading.Thread(target=servidor.serve_forever, daemon=True)
    thread.start()
    yield servidor
    servidor.shutdown()
    servidor.server_close()


def post(url, corpo, token="tk") -> tuple[int, dict]:
    cabecalhos = {"Content-Type": "application/json"}
    if token:
        cabecalhos["Authorization"] = f"Bearer {token}"
    pedido = urllib.request.Request(url + inference.ROTA_LOTE, data=json.dumps(corpo).encode(), headers=cabecalhos)
    try:
        with urllib.request.urlopen(pedido, timeout=5) as resposta:
            return resposta.status, json.loads(resposta.read())
    except urllib.error.HTTPError as erro:
        return erro.code, json.loads(erro.read())


def test_probabilidade_falsa_e_estavel_e_fica_entre_0_e_1() -> None:
    assert f.probabilidade_falsa("a") == f.probabilidade_falsa("a")
    assert all(0 <= f.probabilidade_falsa(str(n)) <= 1 for n in range(100))


@pytest.mark.parametrize(
    "mudanca, status",
    [
        ({}, "ok"),
        ({"satelite": "SATELITE-X"}, "satelite_desconhecido"),
        ({"lat": 40.0}, "entrada_invalida"),
        ({"risco_fogo": 1.5}, "entrada_invalida"),
        ({"bioma": "Marte"}, "entrada_invalida"),
        ({"bioma": None}, "ok"),  # Bioma pode faltar, como na API real
        ({"risco_fogo": -999}, "ok"),  # -999 é "sem dado", vira nulo
        ({"id": None}, "entrada_invalida"),
    ],
)
def test_status_de_cada_item(mudanca, status) -> None:
    item = f.avaliar_item({**FOCO, **mudanca}, SATELITES)
    assert item["status"] == status
    if status == "ok":
        assert item["intenso"] == (item["probabilidade_intenso"] >= f.LIMIAR_DECISAO)
    else:
        assert item["probabilidade_intenso"] is None and item["intenso"] is None


@pytest.mark.parametrize(
    "corpo", [{}, {"focos": []}, {"focos": "x"}, {"focos": [1]}, {"focos": [FOCO] * (inference.MAX_ITENS_LOTE + 1)}]
)
def test_corpo_malformado_e_422(corpo) -> None:
    status, _ = f.responder_lote(corpo, SATELITES)
    assert status == 422


def test_sem_token_e_401(servidor) -> None:
    status, _ = post(servidor.url, {"focos": [FOCO]}, token=None)
    assert status == 401


def test_responde_um_item_por_foco_na_mesma_ordem(servidor) -> None:
    focos = [{**FOCO, "id": "a"}, {**FOCO, "id": "b", "satelite": "SATELITE-X"}, {**FOCO, "id": "c"}]
    status, resposta = post(servidor.url, {"focos": focos})

    assert status == 200
    assert resposta["versao_modelo"] == f.VERSAO_MODELO_FALSA
    assert [item["id"] for item in resposta["itens"]] == ["a", "b", "c"]
    assert [item["status"] for item in resposta["itens"]] == ["ok", "satelite_desconhecido", "ok"]
    assert servidor.tamanhos_dos_lotes == [3]


def test_cliente_da_pipeline_entende_o_duble(servidor) -> None:
    """O mesmo cliente que roda no Dataflow, contra o dublê, sem nenhum outro dublê no meio."""
    api = inference.ClienteApi(servidor.url, "tk", timeout_s=5, tentativas=1)
    linhas, resultado = api.inferir([FOCO, {**FOCO, "id": "b", "lat": 40.0}])
    api.fechar()

    assert resultado.tentativas == 1
    assert [linha[inference.COLUNA_STATUS] for linha in linhas] == ["ok", "entrada_invalida"]
    assert linhas[0][inference.COLUNA_VERSAO] == f.VERSAO_MODELO_FALSA


def test_taxa_de_falha_responde_503() -> None:
    servidor = f.ServidorApiFalsa(0, "tk", SATELITES, taxa_falha=1.0)
    thread = threading.Thread(target=servidor.serve_forever, daemon=True)
    thread.start()
    try:
        status, _ = post(servidor.url, {"focos": [FOCO]})
    finally:
        servidor.shutdown()
        servidor.server_close()
    assert status == 503
