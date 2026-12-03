"""Regras de status da focos_saude (docs/contracts.md, seção Operação)."""

import datetime as dt

import pytest

from comum import regras_saude as r


def test_api_health():
    assert r.api_health(200, 120.0)["status"] == r.OK
    assert r.api_health(503, 80.0)["status"] == r.FALHA
    assert r.api_health(None, 30000.0)["detalhe"] == "sem resposta"


def test_dataflow_desligado_nao_e_problema():
    assert r.dataflow_estado(None) == r.linha("dataflow_estado", r.OK, 0, "nenhum job ativo (desligado)")
    assert r.dataflow_estado("JOB_STATE_RUNNING")["valor"] == 1


@pytest.mark.parametrize(
    "mensagens, idade, rodando, esperado",
    [
        (0, None, False, r.OK),  # Ambiente desligado de propósito
        (0, None, True, r.OK),
        (120, 30, False, r.FALHA),  # Mensagens esperando e ninguém lendo
        (120, 30, True, r.OK),
        (5000, 1800, True, r.ALERTA),  # Job rodando, mas atrasado
    ],
)
def test_pubsub_fila(mensagens, idade, rodando, esperado):
    assert r.pubsub_fila(mensagens, idade, rodando, idade_max_s=900)["status"] == esperado


@pytest.mark.parametrize(
    "atraso, rodando, dias, esperado",
    [
        (None, True, [], r.OK),  # Nada publicado recentemente
        (90, False, ["2026-11-29"], r.OK),  # Job desligado: não cobra
        (0, True, ["2026-11-29"], r.OK),  # Acompanhou a publicação até o fim
        (3, True, ["2026-11-29"], r.OK),
        (45, True, ["2026-11-29"], r.FALHA),  # Parou 45 min antes do fim da publicação
        (None, True, ["2026-11-29"], r.FALHA),  # Publicado e nada chegou
    ],
)
def test_silver_frescor(atraso, rodando, dias, esperado):
    assert r.silver_frescor(atraso, rodando, dias, max_minutos=20)["status"] == esperado


def test_atraso_silver_conta_ate_o_fim_da_publicacao():
    """O replay terminou e o job seguiu ligado: a Silver parada depois do fim não é atraso."""
    fim = dt.datetime(2026, 12, 3, 1, 26, 45, tzinfo=dt.timezone.utc)
    assert r.atraso_silver(fim + dt.timedelta(seconds=14), fim) == 0
    assert r.atraso_silver(fim - dt.timedelta(minutes=30), fim) == 30
    assert r.atraso_silver(None, fim) is None
    # Sem o fim da publicação, a conta vai até agora
    agora = dt.datetime.now(dt.timezone.utc)
    assert r.atraso_silver(agora - dt.timedelta(minutes=5), None) == pytest.approx(5, abs=0.2)


def test_frescor_depois_do_replay_continua_ok():
    """O caso de 03/12: o replay terminou às 01:26 e a verificação das 02:00 achou o job ligado.

    O último foco chega à Silver segundos depois do fim da publicação; a regra
    antiga media até agora (uns 33 min) e acusava falha.
    """
    fim = dt.datetime(2026, 12, 3, 1, 26, 45, tzinfo=dt.timezone.utc)
    atraso = r.atraso_silver(fim + dt.timedelta(seconds=20), fim)
    assert r.silver_frescor(atraso, True, ["2026-11-06"], max_minutos=20)["status"] == r.OK


def test_taxa_falha_api():
    assert r.taxa_falha_api(0, 0, colunas_existem=False, taxa_max=0.05)["status"] == r.OK
    assert r.taxa_falha_api(0, 0, colunas_existem=True, taxa_max=0.05)["status"] == r.OK
    assert r.taxa_falha_api(1000, 10, colunas_existem=True, taxa_max=0.05)["status"] == r.OK
    falha = r.taxa_falha_api(1000, 300, colunas_existem=True, taxa_max=0.05)
    assert falha["status"] == r.FALHA and falha["valor"] == 0.3


def test_jobs():
    assert r.job("job_replay", None, None)["status"] == r.OK
    assert r.job("job_replay", "falha", 2.0)["status"] == r.FALHA
    assert r.job("job_replay", "rodando", None)["status"] == r.OK
    assert r.job("job_download", "sucesso", 10.0, max_horas=36)["status"] == r.OK
    assert r.job("job_download", "sucesso", 50.0, max_horas=36)["status"] == r.ALERTA


def test_erro_na_verificacao_vira_falha_com_motivo():
    item = r.falha_ao_verificar("pubsub_fila", PermissionError("403 monitoring"))
    assert item["status"] == r.FALHA and "PermissionError" in item["detalhe"]


def test_simular_falha_so_muda_a_verificacao_escolhida():
    linhas = [r.api_health(200, 100.0), r.dataflow_estado(None)]
    simuladas = r.simular_falha(linhas)
    assert simuladas[0]["status"] == r.FALHA and "simulada" in simuladas[0]["detalhe"]
    assert simuladas[1] == linhas[1]


def test_email_so_quando_entra_ou_sai_de_falha():
    anteriores = {"api_health": "ok", "pubsub_fila": "falha", "silver_frescor": "ok", "job_replay": "alerta"}
    novas = [
        r.linha("api_health", r.FALHA, None, ""),  # ok -> falha: e-mail
        r.linha("pubsub_fila", r.OK, 0, ""),  # falha -> ok: aviso de volta
        r.linha("silver_frescor", r.ALERTA, 30, ""),  # ok -> alerta: só histórico
        r.linha("job_replay", r.ALERTA, 1, ""),  # sem mudança
        r.linha("job_download", r.FALHA, None, ""),  # primeira linha já em falha: e-mail
    ]
    falhas, recuperadas = r.mudancas_para_email(anteriores, novas)
    assert [i["verificacao"] for i in falhas] == ["api_health", "job_download"]
    assert [i["verificacao"] for i in recuperadas] == ["pubsub_fila"]


def test_falha_repetida_nao_manda_email_de_novo():
    falhas, recuperadas = r.mudancas_para_email({"api_health": "falha"}, [r.linha("api_health", r.FALHA, None, "")])
    assert falhas == [] and recuperadas == []
