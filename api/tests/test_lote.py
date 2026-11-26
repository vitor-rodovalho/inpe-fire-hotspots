"""POST /predict/lote: contrato do manifesto (seção 7.2), com o modelo provisório."""

import json
import logging

import pytest

from app.main import CABECALHO_TEMPO
from app.registro import FormatoJson
from app.schemas import MAX_ITENS_LOTE


@pytest.fixture
def lote(foco):
    """Três focos válidos, com ids e variações de clima e satélite."""
    return [
        foco | {"id": "a"},
        foco | {"id": "b", "satelite": "GOES-19", "bioma": None, "risco_fogo": None},
        foco | {"id": "c", "numero_dias_sem_chuva": 50, "precipitacao": 0.0, "risco_fogo": 1.0},
    ]


def test_um_item_por_foco_na_mesma_ordem(cliente, lote):
    resposta = cliente.post("/predict/lote", json={"focos": lote})
    assert resposta.status_code == 200
    corpo = resposta.json()
    assert corpo["versao_modelo"] == "foco_intenso_provisorio_v0"
    assert [item["id"] for item in corpo["itens"]] == ["a", "b", "c"]
    for item in corpo["itens"]:
        assert item["status"] == "ok"
        assert 0 <= item["probabilidade_intenso"] <= 1
        assert item["intenso"] == (item["probabilidade_intenso"] >= 0.5)
        assert item["erro"] is None
    assert float(resposta.headers[CABECALHO_TEMPO]) >= 0


def test_lote_da_o_mesmo_resultado_do_predict_avulso(cliente, lote):
    """O lote faz uma só chamada ao modelo, mas cada foco precisa dar o mesmo número."""
    itens = cliente.post("/predict/lote", json={"focos": lote}).json()["itens"]
    for foco, item in zip(lote, itens):
        avulso = cliente.post("/predict", json=foco).json()
        assert item["probabilidade_intenso"] == avulso["probabilidade_intenso"]
        assert item["intenso"] == avulso["intenso"]


def test_item_ruim_nao_derruba_o_lote(cliente, foco):
    focos = [
        foco | {"id": "bom"},
        foco | {"id": "sat", "satelite": "SATELITE-X"},
        foco | {"id": "lat", "lat": 40.0},
        foco | {"id": "risco", "risco_fogo": 7.5},
        foco | {"id": "bioma", "bioma": "Savana"},
        {k: v for k, v in foco.items() if k != "satelite"} | {"id": "sem_satelite"},
        foco,  # sem id
    ]
    resposta = cliente.post("/predict/lote", json={"focos": focos})
    assert resposta.status_code == 200
    itens = resposta.json()["itens"]
    assert [item["status"] for item in itens] == [
        "ok", "satelite_desconhecido", "entrada_invalida", "entrada_invalida",
        "entrada_invalida", "entrada_invalida", "entrada_invalida",
    ]  # fmt: skip
    assert [item["id"] for item in itens] == ["bom", "sat", "lat", "risco", "bioma", "sem_satelite", None]
    for item in itens[1:]:
        assert item["probabilidade_intenso"] is None and item["intenso"] is None
        assert item["erro"]
    assert itens[2]["erro"].startswith("lat:")


def test_linha_da_silver_vai_como_esta(cliente, foco):
    """Formato que o Dataflow grava na Silver: horário com " UTC", FRP e colunas a mais."""
    linha_silver = foco | {
        "id": "462370da-1a75-3870-bab6-b6ec778974a0",
        "data_hora_gmt": "2026-10-14 18:42:00.000000 UTC",
        "data_deteccao": "2026-10-14",
        "frp": 35.2,
        "municipio": "ALTA FLORESTA",
        "estado": "MATO GROSSO",
        "publicado_em": "2026-11-20T12:00:00.123+00:00",
    }
    item = cliente.post("/predict/lote", json={"focos": [linha_silver]}).json()["itens"][0]
    assert item["status"] == "ok"
    assert item["probabilidade_intenso"] == cliente.post("/predict", json=foco).json()["probabilidade_intenso"]


def test_lote_cheio_de_500(cliente, foco):
    focos = [foco | {"id": str(i), "lat": -9.0 - i / 100} for i in range(MAX_ITENS_LOTE)]
    resposta = cliente.post("/predict/lote", json={"focos": focos})
    assert resposta.status_code == 200
    assert len(resposta.json()["itens"]) == MAX_ITENS_LOTE


@pytest.mark.parametrize(
    "corpo",
    [
        {"focos": []},  # lista vazia
        {"focos": "não é lista"},
        {},  # sem "focos"
        [{"id": "a"}],  # corpo é lista, não objeto
        {"focos": [1, 2]},  # item que não é objeto
    ],
)
def test_corpo_malformado_da_422_no_lote_inteiro(cliente, corpo):
    assert cliente.post("/predict/lote", json=corpo).status_code == 422


def test_mais_de_500_da_422(cliente, foco):
    focos = [foco | {"id": str(i)} for i in range(MAX_ITENS_LOTE + 1)]
    assert cliente.post("/predict/lote", json={"focos": focos}).status_code == 422


def test_log_do_lote_traz_tamanho_e_status(cliente, foco, caplog):
    focos = [foco | {"id": "a"}, foco | {"id": "b", "satelite": "SATELITE-X"}]
    with caplog.at_level(logging.INFO, logger="api"):
        cliente.post("/predict/lote", json={"focos": focos})
    registro = next(r for r in caplog.records if getattr(r, "rota", None) == "/predict/lote")
    linha = json.loads(FormatoJson().format(registro))
    assert linha["severity"] == "INFO"
    assert linha["status"] == 200
    assert linha["tamanho_lote"] == 2
    assert linha["itens_ok"] == 1
    assert linha["itens_satelite_desconhecido"] == 1
    assert linha["tempo_ms"] >= 0
