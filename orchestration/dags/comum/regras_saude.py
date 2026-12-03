"""Regras de status das verificações de saúde (DAG focos_saude).

Só decisões, sem chamada nenhuma à nuvem: quem coleta os números é a DAG, e
estas funções dizem se o número é ok, alerta ou falha. Assim as regras de
docs/contracts.md (seção Operação) ficam num lugar só e têm teste.

Cada verificação vira um dicionário com as colunas de ops_saude (menos
dag_run_id e verificado_em, que a DAG completa). Este módulo não importa o Airflow.
"""

import datetime as dt

OK, ALERTA, FALHA = "ok", "alerta", "falha"

# Verificações gravadas pela focos_saude, na ordem do e-mail e do painel
VERIFICACOES = (
    "api_health",
    "dataflow_estado",
    "pubsub_fila",
    "silver_frescor",
    "taxa_falha_api",
    "job_download",
    "job_replay",
)


def linha(verificacao: str, status: str, valor: float | None, detalhe: str) -> dict:
    if status not in (OK, ALERTA, FALHA):
        raise ValueError(f"status inválido: {status}")
    return {
        "verificacao": verificacao,
        "status": status,
        "valor": None if valor is None else float(valor),
        "detalhe": detalhe,
    }


def falha_ao_verificar(verificacao: str, erro: Exception) -> dict:
    """A própria verificação deu erro (permissão, rede): conta como falha, com o motivo."""
    return linha(verificacao, FALHA, None, f"erro ao verificar: {type(erro).__name__}: {erro}"[:1000])


def api_health(http_status: int | None, milissegundos: float | None, corpo: str = "") -> dict:
    if http_status == 200:
        return linha("api_health", OK, milissegundos, f"HTTP 200 {corpo}".strip()[:500])
    motivo = "sem resposta" if http_status is None else f"HTTP {http_status}"
    return linha("api_health", FALHA, milissegundos, motivo)


def dataflow_estado(estado: str | None) -> dict:
    """Desligar o job é uma escolha (controle de custo): o problema aparece na fila."""
    if estado is None:
        return linha("dataflow_estado", OK, 0, "nenhum job ativo (desligado)")
    return linha("dataflow_estado", OK, 1, f"job ativo: {estado}")


def pubsub_fila(mensagens: int, idade_s: float | None, job_rodando: bool, idade_max_s: float) -> dict:
    if mensagens == 0:
        return linha("pubsub_fila", OK, 0, "fila vazia")
    if not job_rodando:
        return linha("pubsub_fila", FALHA, mensagens, f"{mensagens} mensagens esperando e nenhum job do Dataflow")
    if idade_s is not None and idade_s > idade_max_s:
        return linha(
            "pubsub_fila", ALERTA, mensagens, f"{mensagens} mensagens; a mais antiga espera há {idade_s:.0f} s"
        )
    idade = f"{idade_s:.0f} s" if idade_s is not None else "idade desconhecida"
    return linha("pubsub_fila", OK, mensagens, f"{mensagens} mensagens em processamento ({idade})")


def atraso_silver(ultimo_ingerido_em: dt.datetime | None, fim_publicacao: dt.datetime | None) -> float | None:
    """Minutos que a Silver parou antes do fim da publicação: 0 se ela acompanhou até o fim.

    Depois que o replay termina, a Silver para de receber focos, e isso é o
    esperado. Por isso a conta é até o fim da publicação, e não até agora:
    medir até agora acusaria falha em todo replay com o job ainda ligado.
    Sem foco gravado, devolve None.
    """
    if ultimo_ingerido_em is None:
        return None
    if fim_publicacao is None:
        fim_publicacao = dt.datetime.now(dt.timezone.utc)
    return round(max(0.0, (fim_publicacao - ultimo_ingerido_em).total_seconds() / 60), 1)


def silver_frescor(atraso_min: float | None, job_rodando: bool, dias_recentes: list, max_minutos: float) -> dict:
    """Só cobra quando há dia publicado nas últimas 24 h e o job está rodando.

    atraso_min vem de atraso_silver. Mensagens paradas na fila com o job ligado
    são da pubsub_fila; aqui a pergunta é se a Silver acompanhou a publicação.
    """
    if not dias_recentes:
        return linha("silver_frescor", OK, atraso_min, "nenhum dia publicado nas últimas 24 h")
    if not job_rodando:
        return linha("silver_frescor", OK, atraso_min, "job do Dataflow desligado")
    if atraso_min is None:
        return linha("silver_frescor", FALHA, None, "dias publicados, mas nenhum foco deles na Silver")
    if atraso_min > max_minutos:
        return linha(
            "silver_frescor", FALHA, atraso_min, f"a Silver parou {atraso_min:.0f} min antes do fim da publicação"
        )
    return linha("silver_frescor", OK, atraso_min, f"a Silver acompanhou a publicação (atraso de {atraso_min:.0f} min)")


def taxa_falha_api(focos: int, falhas: int, colunas_existem: bool, taxa_max: float) -> dict:
    if not colunas_existem:
        return linha("taxa_falha_api", OK, None, "Silver ainda sem as colunas de inferência (sql/streaming/04)")
    if focos == 0:
        return linha("taxa_falha_api", OK, 0, "nenhum foco gravado na última hora")
    taxa = falhas / focos
    detalhe = f"{falhas} de {focos} focos com falha_api na última hora ({taxa:.1%})"
    return linha("taxa_falha_api", FALHA if taxa > taxa_max else OK, round(taxa, 4), detalhe)


def job(
    verificacao: str,
    ultima: str | None,
    horas_desde_sucesso: float | None,
    max_horas: float | None = None,
) -> dict:
    """Estado de um Cloud Run Job pela última execução.

    ultima: 'sucesso', 'falha', 'rodando' ou None (nunca executado).
    max_horas: se dado, sucesso mais antigo que isso vira alerta (job diário parado).
    """
    valor = None if horas_desde_sucesso is None else round(horas_desde_sucesso, 1)
    if ultima is None:
        return linha(verificacao, OK, None, "nenhuma execução ainda")
    if ultima == "falha":
        return linha(verificacao, FALHA, valor, "a última execução falhou")
    if max_horas is not None and (horas_desde_sucesso is None or horas_desde_sucesso > max_horas):
        return linha(verificacao, ALERTA, valor, f"nenhum sucesso nas últimas {max_horas:.0f} h")
    if ultima == "rodando":
        return linha(verificacao, OK, valor, "executando agora")
    return linha(verificacao, OK, valor, "a última execução terminou com sucesso")


def simular_falha(linhas: list[dict], verificacao: str = "api_health") -> list[dict]:
    """Parâmetro simular_falha da DAG: força uma verificação a falhar, para a demo do e-mail."""
    return [
        linha(verificacao, FALHA, item["valor"], "falha simulada (parâmetro simular_falha)")
        if item["verificacao"] == verificacao
        else item
        for item in linhas
    ]


def mudancas_para_email(anteriores: dict[str, str], novas: list[dict]) -> tuple[list[dict], list[dict]]:
    """Quais verificações justificam e-mail, comparando com o último status gravado.

    Devolve (novas_falhas, recuperadas):
      - novas_falhas: status 'falha' agora e outro status antes (ou nenhum);
      - recuperadas: 'falha' antes e outro status agora (aviso de volta ao normal).
    Mudanças entre ok e alerta não mandam e-mail: ficam só no histórico.
    """
    novas_falhas, recuperadas = [], []
    for item in novas:
        antes = anteriores.get(item["verificacao"])
        if item["status"] == FALHA and antes != FALHA:
            novas_falhas.append(item)
        elif antes == FALHA and item["status"] != FALHA:
            recuperadas.append(item)
    return novas_falhas, recuperadas
