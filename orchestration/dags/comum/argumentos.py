"""Dia, mês e argumentos dos Cloud Run Jobs, calculados a partir dos parâmetros das DAGs.

Os argumentos seguem os scripts de ingestion/ (download_inpe.py e
replay_pubsub.py) e a tabela de docs/contracts.md (seção Operação).

O "dia anterior" sai do relógio em UTC, e não do logical_date: no Airflow 3,
uma execução disparada à mão pode não ter logical_date.

Este módulo não importa o Airflow.
"""

import datetime as dt


def hoje_utc() -> dt.date:
    return dt.datetime.now(dt.timezone.utc).date()


def dia_alvo(parametro: str | None, hoje: dt.date) -> dt.date:
    """Parâmetro 'AAAA-MM-DD', ou ontem (UTC) se vier vazio."""
    if parametro and parametro.strip():
        dia = dt.date.fromisoformat(parametro.strip())
        if dia >= hoje:
            raise ValueError(f"dia {dia} ainda não terminou: o INPE só fecha o arquivo diário depois")
        return dia
    return hoje - dt.timedelta(days=1)


def mes_alvo(parametro: str | None, hoje: dt.date) -> dt.date:
    """Parâmetro 'AAAA-MM' (1º dia do mês), ou o último mês fechado."""
    if parametro and parametro.strip():
        mes = dt.date.fromisoformat(parametro.strip() + "-01")
    else:
        mes = (hoje.replace(day=1) - dt.timedelta(days=1)).replace(day=1)
    if mes >= hoje.replace(day=1):
        raise ValueError(f"o mês {mes:%Y-%m} ainda não fechou")
    return mes


def download_diario(dia: dt.date, dias_janela: int) -> list[str]:
    """Baixa os últimos dias_janela dias até o dia alvo: recupera arquivos que atrasaram.

    O download é idempotente: o que já está no bucket, igual, não é baixado de novo.
    """
    inicio = dia - dt.timedelta(days=max(1, dias_janela) - 1)
    return ["--tipo", "diario", "--inicio", inicio.isoformat(), "--fim", dia.isoformat()]


def download_mensal(mes: dt.date) -> list[str]:
    return ["--tipo", "mensal", "--inicio", f"{mes:%Y-%m}"]


def replay(dia: dt.date, fator: float, topico_teste: str | None = None) -> list[str]:
    """Publica um dia. Com topico_teste, vai para o tópico que o Dataflow de produção não lê."""
    argumentos = ["--inicio", dia.isoformat(), "--fator", f"{fator:g}"]
    if topico_teste:
        argumentos += ["--topico", topico_teste]
    return argumentos
