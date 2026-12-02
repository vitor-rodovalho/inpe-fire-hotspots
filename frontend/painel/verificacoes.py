"""Como mostrar as verificações de ops_saude, que a DAG focos_saude grava.

O "valor" de cada verificação tem uma unidade própria (docs/contracts.md, seção
Operação), e o "detalhe" é um texto da DAG ou, na conciliacao_streaming, um
JSON com a contagem de cada dia (sql/ops/consultas/01). As funções daqui
transformam os dois em texto para os cartões, sem depender do Streamlit.
"""

import json
import math

from painel import formato

# =============================================================================
# Constantes
# =============================================================================
NOMES = {
    "api_health": "API (/health)",
    "dataflow_estado": "Job do Dataflow",
    "pubsub_fila": "Fila do Pub/Sub",
    "silver_frescor": "Frescor da Silver",
    "taxa_falha_api": "Taxa de falha da API",
    "job_download": "Job de download",
    "job_replay": "Job de replay",
    "conciliacao_streaming": "Conciliação com o mensal",
}
TAMANHO_MAX_DETALHE = 160   # Caracteres no cartão; o detalhe inteiro fica na dica do gráfico
# =============================================================================


def nome(verificacao: str) -> str:
    return NOMES.get(verificacao, verificacao)


def _vazio(valor) -> bool:
    return valor is None or (isinstance(valor, float) and math.isnan(valor))


def valor_legivel(verificacao: str, valor: float | None) -> str | None:
    """O valor com a unidade da verificação, ou None se não houver valor."""
    if _vazio(valor):
        return None
    if verificacao == "api_health":
        return f"{formato.inteiro(valor)} ms" if valor < 1000 else f"{formato.decimal(valor / 1000, 1)} s"
    if verificacao == "dataflow_estado":
        return "ligado" if valor >= 1 else "desligado"
    if verificacao == "pubsub_fila":
        return f"{formato.inteiro(valor)} mensagens" if valor != 1 else "1 mensagem"
    if verificacao == "silver_frescor":
        return f"{formato.decimal(valor, 1)} min"
    if verificacao == "taxa_falha_api":
        return formato.percentual(valor)
    if verificacao in ("job_download", "job_replay"):
        return f"{formato.decimal(valor, 1)} h desde o último sucesso"
    if verificacao == "conciliacao_streaming":
        return f"cobertura média {formato.percentual(valor)}"
    return f"{valor:g}"


def dias_conciliacao(detalhe: str | None) -> list[dict]:
    """Os dias do JSON da conciliacao_streaming; lista vazia se o detalhe não for esse JSON."""
    try:
        dados = json.loads(detalhe or "")
    except ValueError:
        return []
    dias = dados.get("dias") if isinstance(dados, dict) else None
    return [d for d in dias or [] if isinstance(d, dict)]


def _resumo_conciliacao(dias: list[dict]) -> str:
    validos = [d for d in dias if d.get("cobertura") is not None]
    if not validos:
        return f"{len(dias)} dia(s) publicado(s)"
    pior = min(validos, key=lambda d: d["cobertura"])
    dia = "/".join(reversed(str(pior.get("dia", "")).split("-")[1:]))   # 2026-10-07 -> 07/10
    return (
        f"{len(dias)} dia(s) publicado(s); pior dia {dia}: {formato.percentual(pior['cobertura'])} "
        f"({formato.inteiro(pior.get('streaming', 0))} de {formato.inteiro(pior.get('oficial', 0))} focos)"
    )


def detalhe_legivel(verificacao: str, detalhe: str | None) -> str:
    """O detalhe em uma linha curta: resume o JSON da conciliação e o corpo do /health."""
    if _vazio(detalhe) or not detalhe:
        return ""
    if verificacao == "conciliacao_streaming":
        dias = dias_conciliacao(detalhe)
        if dias:
            return _resumo_conciliacao(dias)
    if verificacao == "api_health" and detalhe.startswith("HTTP 200 {"):
        try:
            versao = json.loads(detalhe[len("HTTP 200 "):]).get("versao_modelo")
        except ValueError:
            versao = None
        if versao:
            return f"HTTP 200, modelo {versao}"
    if len(detalhe) > TAMANHO_MAX_DETALHE:
        return detalhe[:TAMANHO_MAX_DETALHE - 3].rstrip() + "..."
    return detalhe
