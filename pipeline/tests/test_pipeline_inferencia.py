"""Teste de ponta a ponta do modo sem nuvem: arquivo do replay, pipeline inteiro e dublê da API.

Roda o main.py como o run_local.sh --offline roda, numa pasta temporária, e
confere o que chega em cada tabela. Leva poucos segundos.
"""

import json
import re
import threading

import pytest

import api_falsa
import main
from focos_stream import inference

REFERENCIAS = "references_example.json"  # O pytest roda a partir de pipeline/
TOKEN = "tk"
SATELITES = ("GOES-19", "NOAA-20", "SATELITE-X", "METOP-B")
QTD_FOCOS = 7


def mensagem(foco) -> dict:
    return {"data": json.dumps(foco), "attributes": {"id": foco["id"], "ts_evento": "2026-10-14T18:00:00Z"}}


@pytest.fixture
def arquivo_do_replay(tmp_path) -> str:
    """7 focos válidos (2 de satélite fora da tabela), 1 mensagem quebrada e 1 repetida."""
    with open("tests/data/sample_hotspot.json", encoding="utf-8") as arquivo:
        base = json.load(arquivo)
    focos = [{**base, "id": f"foco-{n}", "satelite": SATELITES[n % len(SATELITES)]} for n in range(QTD_FOCOS)]
    linhas = [mensagem(foco) for foco in focos]
    linhas.append({"data": "{quebrado", "attributes": {"id": "x", "ts_evento": "2026-10-14T18:00:00Z"}})
    linhas.append(linhas[0])
    caminho = tmp_path / "mensagens.jsonl"
    caminho.write_text("\n".join(json.dumps(linha) for linha in linhas) + "\n", encoding="utf-8")
    return str(caminho)


@pytest.fixture
def duble(monkeypatch):
    satelites, _ = main.references.ler_de_arquivo(REFERENCIAS)
    servidor = api_falsa.ServidorApiFalsa(0, TOKEN, satelites)
    thread = threading.Thread(target=servidor.serve_forever, daemon=True)
    thread.start()
    monkeypatch.setenv(main.VARIAVEL_TOKEN_LOCAL, TOKEN)
    yield servidor
    servidor.shutdown()
    servidor.server_close()


def rodar(entrada, saida, url_api, *extras) -> dict[str, list[dict]]:
    main.main(
        [
            "--runner=FnApiRunner",
            f"--entrada={entrada}",
            f"--saida-local={saida}",
            f"--referencias={REFERENCIAS}",
            f"--api-url={url_api}",
            *extras,
        ]
    )
    tabelas = {}
    for tabela in (main.TABELA_SILVER, main.TABELA_ERROS, main.TABELA_AGREGADOS):
        with open(saida / f"{tabela}.jsonl", encoding="utf-8") as arquivo:
            tabelas[tabela] = [json.loads(linha) for linha in arquivo]
    return tabelas


def test_todo_foco_valido_chega_na_silver_com_a_previsao(arquivo_do_replay, tmp_path, duble) -> None:
    tabelas = rodar(arquivo_do_replay, tmp_path / "saida", duble.url, "--api-tamanho-lote=3")

    silver = tabelas[main.TABELA_SILVER]
    assert sorted(linha["id"] for linha in silver) == [f"foco-{n}" for n in range(QTD_FOCOS)]  # Sem a repetida
    status = {linha["id"]: linha[inference.COLUNA_STATUS] for linha in silver}
    assert status["foco-2"] == status["foco-6"] == "satelite_desconhecido"
    assert all(status[f"foco-{n}"] == "ok" for n in (0, 1, 3, 4, 5))
    assert all(linha[inference.COLUNA_VERSAO] == api_falsa.VERSAO_MODELO_FALSA for linha in silver)
    assert len(tabelas[main.TABELA_ERROS]) == 1

    # Os lotes respeitam o tamanho e, somados, levam todos os focos uma única vez
    assert max(duble.tamanhos_dos_lotes) <= 3
    assert sum(duble.tamanhos_dos_lotes) == QTD_FOCOS


def test_janelas_seguem_iguais_com_a_inferencia(arquivo_do_replay, tmp_path, duble) -> None:
    """O ramo das janelas não passa pela API: os agregados contam os mesmos focos da Silver."""
    tabelas = rodar(arquivo_do_replay, tmp_path / "saida", duble.url)

    (janela,) = tabelas[main.TABELA_AGREGADOS]
    assert janela["qtd_focos"] == QTD_FOCOS
    assert janela["inicio_janela"].startswith("2026-10-14 18:00:00")


def test_api_fora_do_ar_nao_perde_focos(arquivo_do_replay, tmp_path, monkeypatch) -> None:
    monkeypatch.setenv(main.VARIAVEL_TOKEN_LOCAL, TOKEN)
    # Porta 9 (discard) em 127.0.0.1: a conexão é recusada na hora
    tabelas = rodar(arquivo_do_replay, tmp_path / "saida", "http://127.0.0.1:9", "--api-tentativas=1")

    silver = tabelas[main.TABELA_SILVER]
    assert len(silver) == QTD_FOCOS
    assert all(linha[inference.COLUNA_STATUS] == inference.STATUS_FALHA_API for linha in silver)
    assert all(linha[inference.COLUNA_PROBABILIDADE] is None for linha in silver)
    assert len(tabelas[main.TABELA_AGREGADOS]) == 1


def test_recusa_lote_acima_do_limite_do_contrato(arquivo_do_replay, tmp_path, duble) -> None:
    with pytest.raises(SystemExit):
        rodar(arquivo_do_replay, tmp_path / "saida", duble.url, f"--api-tamanho-lote={inference.MAX_ITENS_LOTE + 1}")


def test_aceita_os_nomes_de_parametro_do_flex_template(arquivo_do_replay, tmp_path, duble) -> None:
    """O Flex Template passa --api_url, --api_tamanho_lote... (com "_", como no metadata.json)."""
    saida = tmp_path / "saida"
    main.main(
        [
            "--runner=FnApiRunner",
            f"--entrada={arquivo_do_replay}",
            f"--saida-local={saida}",
            f"--referencias={REFERENCIAS}",
            f"--api_url={duble.url}",
            "--api_tamanho_lote=2",
        ]
    )
    assert max(duble.tamanhos_dos_lotes) <= 2
    assert sum(duble.tamanhos_dos_lotes) == QTD_FOCOS


def test_metadata_do_template_tem_as_opcoes_do_main() -> None:
    """Todo parâmetro do metadata.json precisa ser uma opção que o main.py entende."""
    with open("metadata.json", encoding="utf-8") as arquivo:
        nomes = [parametro["name"] for parametro in json.load(arquivo)["parameters"]]
    argumentos = [f"--{nome}=1" for nome in nomes]  # 1 serve para texto, inteiro e decimal
    conhecidos, desconhecidos = main.criar_parser().parse_known_args(argumentos)
    assert desconhecidos == []
    assert {"projeto", "api_url"} <= set(vars(conhecidos))


def test_regexes_do_metadata_passam_no_dataflow() -> None:
    r"""O Dataflow recusa o template se uma regex do metadata.json não for POSIX (\s, \d, \w)
    ou se for grande demais: uma repetição como {2,254} vira um programa acima do limite dele."""
    with open("metadata.json", encoding="utf-8") as arquivo:
        parametros = json.load(arquivo)["parameters"]
    regexes = {parametro["name"]: parametro.get("regexes", []) for parametro in parametros}
    for nome, lista in regexes.items():
        for regex in lista:
            assert re.search(r"\\[dDsSwWbB]", regex) is None, f"{nome}: {regex}"
            limites = [int(maximo) for maximo in re.findall(r"\{\d*,(\d+)\}", regex)]
            assert all(maximo <= 30 for maximo in limites), f"{nome}: {regex}"
    url = re.compile(regexes["api_url"][0])
    assert url.match("https://api-foco-intenso-21360820866.us-central1.run.app")
    assert not url.match("https://api-foco-intenso-21360820866.us-central1.run.app/predict")
    assinatura = re.compile(regexes["assinatura"][0])
    assert assinatura.match("focos-replay-teste-dataflow")
    assert not assinatura.match("projects/inpe-fire-hotspots/subscriptions/focos-replay-dataflow")
