"""Cliente do POST /predict usado pela página do simulador.

Toda chamada tem timeout. Timeout, falha de conexão, 429 e 5xx são tentados de
novo, até config.API_TENTATIVAS vezes, com espera exponencial; o motivo de cada
falha vai para o log. 401 e 422 não são repetidos: são erro do token ou do
foco, e repetir daria o mesmo resultado.

A primeira tentativa usa um timeout maior (config.API_TIMEOUT_PRIMEIRA_S),
porque fora do dia da apresentação a API fica com 0 instâncias e a primeira
chamada acorda o serviço.
"""

import datetime as dt
import logging
import time

import requests

from painel import config

log = logging.getLogger(__name__)

# =============================================================================
# Constantes
# =============================================================================
ESPERA_BASE_S = 0.5             # Esperas de 0,5 s, 1 s, 2 s...
STATUS_REPETIR = {429, 500, 502, 503, 504}
# =============================================================================


class ErroApi(Exception):
    """Falha que a página mostra para o usuário, com a mensagem pronta."""


def montar_foco(
    satelite: str,
    data_hora: dt.datetime,
    lat: float,
    lon: float,
    bioma: str | None,
    numero_dias_sem_chuva: float | None,
    precipitacao: float | None,
    risco_fogo: float | None,
) -> dict:
    """Corpo do POST /predict, com os nomes da Silver (docs/contracts.md). O FRP não entra."""
    return {
        "satelite": satelite,
        "data_hora_gmt": data_hora.strftime("%Y-%m-%dT%H:%M:%SZ"),
        "lat": lat,
        "lon": lon,
        "bioma": bioma or None,
        "numero_dias_sem_chuva": numero_dias_sem_chuva,
        "precipitacao": precipitacao,
        "risco_fogo": risco_fogo,
    }


def _mensagem_422(resposta: requests.Response) -> str:
    try:
        detalhe = resposta.json().get("detail")
    except ValueError:
        return resposta.text[:300]
    if isinstance(detalhe, list):
        return "; ".join(str(item.get("msg", item)) for item in detalhe)
    return str(detalhe)


def prever(
    foco: dict,
    url: str = config.API_URL,
    token: str = config.API_TOKEN,
    tentativas: int = config.API_TENTATIVAS,
    sessao: requests.Session | None = None,
    esperar=time.sleep,
) -> tuple[dict, float]:
    """(resposta do /predict, milissegundos da chamada que deu certo). Levanta ErroApi."""
    if not url or not token:
        raise ErroApi("Simulador sem API configurada: defina API_URL e API_TOKEN (veja frontend/README.md).")
    sessao = sessao or requests.Session()
    cabecalhos = {"Authorization": f"Bearer {token}"}
    motivo = ""
    for tentativa in range(1, tentativas + 1):
        timeout = config.API_TIMEOUT_PRIMEIRA_S if tentativa == 1 else config.API_TIMEOUT_S
        inicio = time.perf_counter()
        try:
            resposta = sessao.post(f"{url}/predict", json=foco, headers=cabecalhos, timeout=timeout)
        except (requests.Timeout, requests.ConnectionError) as erro:
            motivo = f"{type(erro).__name__}: {erro}"
        else:
            ms = (time.perf_counter() - inicio) * 1000
            if resposta.status_code == 200:
                return resposta.json(), ms
            if resposta.status_code == 401:
                raise ErroApi("A API recusou o token (401). Confira o segredo do token no deploy do painel.")
            if resposta.status_code == 422:
                raise ErroApi(f"A API recusou o foco (422): {_mensagem_422(resposta)}")
            if resposta.status_code not in STATUS_REPETIR:
                raise ErroApi(f"Resposta inesperada da API: {resposta.status_code} {resposta.text[:300]}")
            motivo = f"HTTP {resposta.status_code}"
        log.warning("Chamada ao /predict falhou (tentativa %d de %d): %s", tentativa, tentativas, motivo)
        if tentativa < tentativas:
            esperar(ESPERA_BASE_S * 2 ** (tentativa - 1))
    raise ErroApi(f"A API não respondeu depois de {tentativas} tentativas ({motivo}).")
