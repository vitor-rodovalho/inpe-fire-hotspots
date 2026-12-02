"""Dia, mês e argumentos dos Jobs; textos dos e-mails de alerta."""

import datetime as dt

import pytest

from comum import alertas, argumentos

HOJE = dt.date(2026, 12, 1)


def test_dia_alvo_padrao_e_ontem():
    assert argumentos.dia_alvo("", HOJE) == dt.date(2026, 11, 30)
    assert argumentos.dia_alvo(None, HOJE) == dt.date(2026, 11, 30)
    assert argumentos.dia_alvo(" 2026-10-25 ", HOJE) == dt.date(2026, 10, 25)


def test_dia_que_nao_terminou_e_recusado():
    with pytest.raises(ValueError, match="não terminou"):
        argumentos.dia_alvo("2026-12-01", HOJE)


def test_mes_alvo_padrao_e_o_ultimo_fechado():
    assert argumentos.mes_alvo("", HOJE) == dt.date(2026, 11, 1)
    assert argumentos.mes_alvo("2026-10", HOJE) == dt.date(2026, 10, 1)
    with pytest.raises(ValueError, match="não fechou"):
        argumentos.mes_alvo("2026-12", HOJE)


def test_argumentos_dos_jobs_seguem_os_scripts_de_ingestion():
    assert argumentos.download_diario(dt.date(2026, 11, 30), 3) == [
        "--tipo", "diario", "--inicio", "2026-11-28", "--fim", "2026-11-30",
    ]
    assert argumentos.download_mensal(dt.date(2026, 10, 1)) == ["--tipo", "mensal", "--inicio", "2026-10"]
    assert argumentos.replay(dt.date(2026, 11, 30), 600.0) == ["--inicio", "2026-11-30", "--fator", "600"]
    assert argumentos.replay(dt.date(2026, 11, 30), 600.0, "focos-replay-teste")[-2:] == [
        "--topico", "focos-replay-teste",
    ]


def test_email_de_falha_de_tarefa():
    assunto, corpo = alertas.texto_falha_tarefa("focos_saude", "api_health", "manual__1", "boom", 2)
    assert assunto == "[focos][FALHA] focos_saude.api_health"
    assert "depois de 2 tentativa(s)" in corpo and "boom" in corpo
    assert "http://localhost:8080/dags/focos_saude/runs/manual__1" in corpo


def test_email_das_mudancas_da_saude():
    falha = {"verificacao": "api_health", "status": "falha", "valor": None, "detalhe": "HTTP 503"}
    volta = {"verificacao": "pubsub_fila", "status": "ok", "valor": 0.0, "detalhe": "fila vazia"}
    assunto, corpo = alertas.texto_mudancas([falha], [volta], "focos_saude", "r1")
    assert assunto == "[focos][FALHA] api_health"
    assert "Passaram a falhar" in corpo and "Voltaram ao normal" in corpo
    assunto_ok, _ = alertas.texto_mudancas([], [volta], "focos_saude", "r2")
    assert assunto_ok == "[focos][OK] pubsub_fila de volta ao normal"


def test_montar_email():
    mensagem = alertas.montar_email("conta@gmail.com", ["a@x.com", "b@y.com"], "[focos][OK] x", "corpo")
    assert mensagem["To"] == "a@x.com, b@y.com"
    assert mensagem["Subject"] == "[focos][OK] x"


def test_callback_nunca_levanta_erro(monkeypatch):
    def explodir(*_):
        raise RuntimeError("SMTP fora do ar")

    monkeypatch.setattr(alertas, "enviar", explodir)
    alertas.ao_falhar({"run_id": "r", "exception": "x", "ti": None, "dag": type("D", (), {"dag_id": "d"})()})
