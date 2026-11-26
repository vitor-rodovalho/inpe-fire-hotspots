"""Replay como Cloud Run Job: tópico escolhido, estado em /tmp e código de saída.

Sem nuvem: o cliente do Pub/Sub é trocado por um falso, que só anota o que
recebeu.
"""

import concurrent.futures
import importlib
import json
import signal

import pytest

import replay_pubsub

CABECALHO_CSV = "id,lat,lon,data_hora_gmt,satelite,estado,bioma,frp"
LINHAS_CSV = [
    "a,-9.5,-56.2,2026-10-14 18:40:00,GOES-19,MATO GROSSO,Amazônia,35.2",
    "b,-9.6,-56.3,2026-10-14 18:40:00,GOES-19,MATO GROSSO,Amazônia,",
    "c,-10.1,-50.0,2026-10-14 18:50:00,NOAA-20,PARÁ,Cerrado,12.0",
]


class PublicadorFalso:
    """Imita o PublisherClient: anota as mensagens e devolve futuros já resolvidos."""

    def __init__(self, erro_no_envio=False, interromper_na=None):
        self.publicadas = []
        self.erro_no_envio = erro_no_envio
        self.interromper_na = interromper_na

    def topic_path(self, projeto, topico):
        return f"projects/{projeto}/topics/{topico}"

    def publish(self, topico, corpo, **atributos):
        if self.interromper_na is not None and len(self.publicadas) == self.interromper_na:
            raise KeyboardInterrupt
        self.publicadas.append((topico, json.loads(corpo), atributos))
        futuro = concurrent.futures.Future()
        if self.erro_no_envio:
            futuro.set_exception(RuntimeError("Pub/Sub fora do ar"))
        else:
            futuro.set_result("id-da-mensagem")
        return futuro

    def stop(self):
        pass


@pytest.fixture
def csv_diario(tmp_path):
    caminho = tmp_path / "focos_diario_br_20261014.csv"
    caminho.write_text("\n".join([CABECALHO_CSV, *LINHAS_CSV]) + "\n", encoding="utf-8")
    return str(caminho)


@pytest.fixture
def ambiente(tmp_path, monkeypatch):
    """Projeto definido, estado numa pasta temporária e SIGTERM do pytest intocado."""
    monkeypatch.setattr(replay_pubsub, "PROJECT_ID", "projeto-teste")
    monkeypatch.setattr(replay_pubsub, "ARQUIVO_ESTADO", str(tmp_path / "estado.json"))
    monkeypatch.setattr(signal, "signal", lambda *args: None)
    return tmp_path


def rodar(monkeypatch, publicador, *argumentos):
    monkeypatch.setattr(replay_pubsub, "criar_publicador", lambda: publicador)
    monkeypatch.setattr("sys.argv", ["replay_pubsub.py", *argumentos])
    replay_pubsub.main()


def test_estado_vem_da_variavel_de_ambiente(monkeypatch, tmp_path):
    caminho = str(tmp_path / "replay_state.json")
    monkeypatch.setenv("REPLAY_ARQUIVO_ESTADO", caminho)
    try:
        assert importlib.reload(replay_pubsub).ARQUIVO_ESTADO == caminho
    finally:
        monkeypatch.delenv("REPLAY_ARQUIVO_ESTADO")
        importlib.reload(replay_pubsub)


def test_publica_no_topico_pedido_sem_gravar_estado(monkeypatch, ambiente, csv_diario):
    publicador = PublicadorFalso()
    rodar(monkeypatch, publicador, "--arquivos", csv_diario, "--intervalo-fixo", "0", "--topico", "focos-replay-teste")
    assert [topico for topico, _, _ in publicador.publicadas] == [
        "projects/projeto-teste/topics/focos-replay-teste"
    ] * 3
    assert [atributos["id"] for _, _, atributos in publicador.publicadas] == ["a", "b", "c"]
    assert publicador.publicadas[0][2]["ts_evento"] == "2026-10-14T18:40:00Z"
    assert "publicado_em" in publicador.publicadas[0][1]
    # Teste no tópico de teste não pode bloquear o replay de produção
    assert not (ambiente / "estado.json").exists()


def test_topico_de_producao_grava_o_ultimo_horario(monkeypatch, ambiente, csv_diario):
    rodar(monkeypatch, PublicadorFalso(), "--arquivos", csv_diario, "--intervalo-fixo", "0")
    estado = json.loads((ambiente / "estado.json").read_text(encoding="utf-8"))
    assert estado["ultimo_instante"].startswith("2026-10-14T18:50:00")


def test_falha_de_envio_sai_com_codigo_1(monkeypatch, ambiente, csv_diario):
    with pytest.raises(SystemExit) as saida:
        rodar(monkeypatch, PublicadorFalso(erro_no_envio=True), "--arquivos", csv_diario, "--intervalo-fixo", "0")
    assert saida.value.code == replay_pubsub.CODIGO_FALHA


def test_interrupcao_sai_com_codigo_1(monkeypatch, ambiente, csv_diario):
    publicador = PublicadorFalso(interromper_na=1)
    with pytest.raises(SystemExit) as saida:
        rodar(monkeypatch, publicador, "--arquivos", csv_diario, "--intervalo-fixo", "0")
    assert saida.value.code == replay_pubsub.CODIGO_FALHA
    assert len(publicador.publicadas) == 1


def test_sigterm_vira_interrupcao():
    with pytest.raises(KeyboardInterrupt):
        replay_pubsub._interromper_no_sigterm(signal.SIGTERM, None)


def test_sem_inicio_nem_arquivos_e_recusado(monkeypatch):
    """Assim o Job executado sem argumentos falha, em vez de publicar algo por padrão."""
    monkeypatch.setattr("sys.argv", ["replay_pubsub.py"])
    with pytest.raises(SystemExit) as saida:
        replay_pubsub.main()
    assert saida.value.code == 2


def test_saida_offline_grava_jsonl(monkeypatch, ambiente, csv_diario):
    destino = ambiente / "mensagens.jsonl"
    monkeypatch.setattr("sys.argv", ["replay_pubsub.py", "--arquivos", csv_diario, "--saida", str(destino)])
    replay_pubsub.main()
    linhas = [json.loads(linha) for linha in destino.read_text(encoding="utf-8").splitlines()]
    assert [linha["attributes"]["id"] for linha in linhas] == ["a", "b", "c"]
    assert json.loads(linhas[2]["data"])["satelite"] == "NOAA-20"
