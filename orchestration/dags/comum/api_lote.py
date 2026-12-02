"""Chamada ao POST /predict/lote da API, usada pela DAG focos_reinferencia.

Mesma política da chamada do Dataflow (manifesto, seção 9):
  - timeout em toda requisição;
  - novas tentativas com espera exponencial só em timeout, erro de conexão,
    429 e 5xx; 4xx de contrato não é repetido (repetir daria o mesmo erro);
  - o motivo de cada falha vai para o log.
Um lote que falha depois das tentativas não derruba os outros: os focos dele
ficam fora de inferencias_reprocessadas e voltam na próxima execução.

Lotes em paralelo (REINFERENCIA_PARALELO), cada linha de execução com a
própria requests.Session (conexão reaproveitada entre os lotes).

Este módulo não importa o Airflow: os testes usam uma sessão falsa.
"""

import datetime as dt
import logging
import threading
import time
from collections.abc import Callable, Iterable
from concurrent.futures import ThreadPoolExecutor

import requests

log = logging.getLogger(__name__)

# =============================================================================
# Constantes
# =============================================================================
ROTA_LOTE = "/predict/lote"
STATUS_REPETIR = {429, 500, 502, 503, 504}
ESPERA_BASE_S = 1.0  # 1 s, 2 s, 4 s... entre as tentativas
# A entrada do /predict (docs/contracts.md); o resto da linha não vai para a API
CAMPOS_ENTRADA = (
    "id",
    "satelite",
    "data_hora_gmt",
    "lat",
    "lon",
    "bioma",
    "numero_dias_sem_chuva",
    "precipitacao",
    "risco_fogo",
)
# =============================================================================


class FalhaApi(Exception):
    """O lote não teve resposta válida depois de todas as tentativas, ou foi recusado (4xx)."""


def dividir(itens: list, tamanho: int) -> list[list]:
    if tamanho <= 0:
        raise ValueError("tamanho do lote precisa ser positivo")
    return [itens[inicio : inicio + tamanho] for inicio in range(0, len(itens), tamanho)]


def _json(valor):
    """Valores do BigQuery para JSON: horário em UTC no formato do contrato, data como texto."""
    if isinstance(valor, dt.datetime):
        if valor.tzinfo is not None:
            valor = valor.astimezone(dt.timezone.utc)
        return valor.strftime("%Y-%m-%dT%H:%M:%SZ")
    if isinstance(valor, dt.date):
        return valor.isoformat()
    return valor


def montar_item(linha: dict) -> dict:
    """Linha da Silver para um item do lote: só a entrada da API, mais o id."""
    return {campo: _json(linha.get(campo)) for campo in CAMPOS_ENTRADA}


def chamar_lote(
    sessao,
    url_base: str,
    token: str,
    itens: list[dict],
    timeout_s: float,
    tentativas: int,
    dormir: Callable[[float], None] = time.sleep,
) -> dict:
    """Manda um lote e devolve o JSON da resposta (versao_modelo e itens)."""
    motivo = ""
    for tentativa in range(1, tentativas + 1):
        try:
            resposta = sessao.post(
                url_base.rstrip("/") + ROTA_LOTE,
                json={"focos": itens},
                headers={"Authorization": f"Bearer {token}"},
                timeout=timeout_s,
            )
        except (requests.Timeout, requests.ConnectionError) as erro:
            motivo = f"{type(erro).__name__}: {erro}"
        else:
            if resposta.status_code == 200:
                return resposta.json()
            if resposta.status_code not in STATUS_REPETIR:
                raise FalhaApi(f"HTTP {resposta.status_code} (não repetido): {resposta.text[:300]}")
            motivo = f"HTTP {resposta.status_code}"
        log.warning("Lote de %d focos, tentativa %d de %d falhou: %s", len(itens), tentativa, tentativas, motivo)
        if tentativa < tentativas:
            dormir(ESPERA_BASE_S * 2 ** (tentativa - 1))
    raise FalhaApi(f"sem resposta depois de {tentativas} tentativas: {motivo}")


def resultados_do_lote(linhas: list[dict], resposta: dict, recebido_em: dt.datetime) -> list[dict]:
    """Junta cada item da resposta ao foco que foi enviado (mesma ordem, conferida pelo id)."""
    itens = resposta.get("itens", [])
    if len(itens) != len(linhas):
        raise FalhaApi(f"a API devolveu {len(itens)} itens para {len(linhas)} focos")
    resultados = []
    for linha, item in zip(linhas, itens):
        if item.get("id") != linha["id"]:
            raise FalhaApi(f"ordem da resposta diferente da enviada: {item.get('id')} != {linha['id']}")
        ok = item.get("status") == "ok"
        resultados.append(
            {
                "id": linha["id"],
                "data_deteccao": _json(linha["data_deteccao"]),
                "probabilidade_intenso": item.get("probabilidade_intenso") if ok else None,
                "previsto_intenso": item.get("intenso") if ok else None,
                "versao_modelo": resposta.get("versao_modelo"),
                "reprocessado_em": recebido_em.isoformat(),
                "status_inferencia": item.get("status"),
            }
        )
    return resultados


def inferir(
    linhas: Iterable[dict],
    url_base: str,
    token: str,
    tamanho_lote: int,
    paralelo: int,
    timeout_s: float,
    tentativas: int,
    nova_sessao: Callable[[], object] = requests.Session,
) -> tuple[list[dict], dict]:
    """Manda todos os focos em lotes e devolve (resultados, resumo).

    resumo: focos, lotes, lotes_com_falha, focos_sem_resposta e a contagem por status.
    """
    linhas = list(linhas)
    lotes = dividir(linhas, tamanho_lote)
    local = threading.local()

    def processar(lote: list[dict]) -> tuple[list[dict], str | None]:
        if not hasattr(local, "sessao"):
            local.sessao = nova_sessao()
        try:
            resposta = chamar_lote(local.sessao, url_base, token, [montar_item(x) for x in lote], timeout_s, tentativas)
            return resultados_do_lote(lote, resposta, dt.datetime.now(dt.timezone.utc)), None
        except FalhaApi as erro:
            log.error("Lote de %d focos ficou sem previsão: %s", len(lote), erro)
            return [], str(erro)

    resultados: list[dict] = []
    erros: list[str] = []
    with ThreadPoolExecutor(max_workers=max(1, paralelo)) as executor:
        for numero, (parcial, erro) in enumerate(executor.map(processar, lotes), start=1):
            resultados.extend(parcial)
            if erro:
                erros.append(erro)
            if numero % 100 == 0:
                log.info("%d de %d lotes processados", numero, len(lotes))

    por_status: dict[str, int] = {}
    for item in resultados:
        por_status[item["status_inferencia"]] = por_status.get(item["status_inferencia"], 0) + 1
    resumo = {
        "focos": len(linhas),
        "lotes": len(lotes),
        "lotes_com_falha": len(erros),
        "focos_sem_resposta": len(linhas) - len(resultados),
        "por_status": por_status,
        "primeiro_erro": erros[0] if erros else None,
    }
    return resultados, resumo
