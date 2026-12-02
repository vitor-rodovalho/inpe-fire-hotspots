"""Inferência dos focos pela API de previsão (POST /predict/lote).

Código sem Apache Beam, para ser testado com pytest sem rede. O passo Inferir
do pipeline só junta os focos em lotes e chama ClienteApi.inferir; as regras
ficam aqui.

Regras do contrato:
  - Uma requisição por lote, nunca uma por foco: o replay publica centenas de
    focos por segundo, e cada requisição tem um custo fixo de rede, token e
    Cloud Run.
  - Até API_TENTATIVAS tentativas, com espera exponencial, só quando a falha
    pode passar sozinha: timeout, queda de conexão, 429 e 5xx. Um 401 ou 422
    não melhora tentando de novo.
  - Se o lote não for respondido, cada foco segue para a Silver com
    status_inferencia = 'falha_api' e previsão nula. Nenhum foco é descartado,
    e a DAG focos_reinferencia recupera esses focos depois.
  - A API responde um item por foco, na mesma ordem. Um item que não bate com
    o foco enviado (id diferente, item faltando, status fora do contrato) vira
    falha_api só para aquele foco.
"""

import dataclasses
import logging
import time
from collections.abc import Callable, Sequence
from typing import Any

import requests

from focos_stream import cleaning

# =============================================================================
# Constantes
# =============================================================================
ROTA_LOTE = "/predict/lote"
MAX_ITENS_LOTE = 500  # Teto de focos por requisição no contrato; acima disso a API responde 422

# O que a API recebe de cada foco: o id e a entrada do /predict. O FRP fica de
# fora de propósito, porque é o que o modelo estima (a API também o ignoraria)
CAMPOS_ENTRADA_API = (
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

# Colunas novas da silver_focos_streaming (sql/streaming/04_silver_colunas_inferencia.sql)
COLUNA_PROBABILIDADE = "probabilidade_intenso"
COLUNA_PREVISTO = "previsto_intenso"
COLUNA_VERSAO = "versao_modelo"
COLUNA_STATUS = "status_inferencia"
COLUNA_INFERIDO_EM = "inferido_em"
COLUNA_LATENCIA = "latencia_inferencia_ms"

STATUS_OK = "ok"
STATUS_FALHA_API = "falha_api"
STATUS_DA_API = frozenset({STATUS_OK, "satelite_desconhecido", "entrada_invalida"})

HTTP_OK = 200
HTTP_MUITAS_REQUISICOES = 429
HTTP_PRIMEIRO_ERRO_SERVIDOR = 500
ESPERA_INICIAL_S = 1.0  # Espera antes da 2ª tentativa; dobra a cada nova tentativa (1 s, 2 s, 4 s...)
CASAS_LATENCIA = 1
# =============================================================================

log = logging.getLogger(__name__)


@dataclasses.dataclass(frozen=True)
class ResultadoChamada:
    """Como foi a chamada de um lote: a resposta (ou None) e o que custou."""

    resposta: dict[str, Any] | None
    latencia_ms: float
    tentativas: int
    motivo_falha: str | None = None  # Preenchido quando resposta é None


def entrada_da_api(foco) -> dict[str, Any]:
    """Só os campos que a API usa, para o corpo da requisição ficar menor."""
    return {campo: foco.get(campo) for campo in CAMPOS_ENTRADA_API}


def montar_pedido(focos) -> dict[str, list[dict[str, Any]]]:
    return {"focos": [entrada_da_api(foco) for foco in focos]}


def _colunas(status, inferido_em, latencia_ms, probabilidade=None, previsto=None, versao=None) -> dict[str, Any]:
    return {
        COLUNA_PROBABILIDADE: probabilidade,
        COLUNA_PREVISTO: previsto,
        COLUNA_VERSAO: versao,
        COLUNA_STATUS: status,
        COLUNA_INFERIDO_EM: cleaning.formatar_timestamp_bq(inferido_em),
        COLUNA_LATENCIA: round(latencia_ms, CASAS_LATENCIA),
    }


def marcar_falha(focos, inferido_em, latencia_ms) -> list[dict[str, Any]]:
    """Todos os focos do lote com status falha_api e previsão nula."""
    return [{**foco, **_colunas(STATUS_FALHA_API, inferido_em, latencia_ms)} for foco in focos]


def anexar_resposta(focos, resposta, inferido_em, latencia_ms) -> list[dict[str, Any]]:
    """
    Cada foco com as colunas da inferência, casado com o item da mesma posição.

    A probabilidade e a classe só são gravadas quando o status do item é ok;
    nos outros status a API já manda nulo, e o nulo é garantido aqui também.
    """
    versao = resposta.get("versao_modelo")
    itens = resposta.get("itens") or []
    linhas = []
    fora_do_contrato = 0
    for posicao, foco in enumerate(focos):
        item = itens[posicao] if posicao < len(itens) else None
        if (
            not isinstance(item, dict)
            or str(item.get("id")) != str(foco.get("id"))
            or item.get("status") not in STATUS_DA_API
        ):
            fora_do_contrato += 1
            linhas.append({**foco, **_colunas(STATUS_FALHA_API, inferido_em, latencia_ms)})
            continue
        status = item["status"]
        ok = status == STATUS_OK
        linhas.append(
            {
                **foco,
                **_colunas(
                    status,
                    inferido_em,
                    latencia_ms,
                    probabilidade=item.get("probabilidade_intenso") if ok else None,
                    previsto=item.get("intenso") if ok else None,
                    versao=versao,
                ),
            }
        )
    if fora_do_contrato or len(itens) != len(focos):
        log.warning(
            "Resposta fora do contrato: %d focos enviados, %d itens recebidos, %d focos marcados como %s",
            len(focos),
            len(itens),
            fora_do_contrato,
            STATUS_FALHA_API,
        )
    return linhas


def _falha_transitoria(status_http) -> bool:
    return status_http == HTTP_MUITAS_REQUISICOES or status_http >= HTTP_PRIMEIRO_ERRO_SERVIDOR


class ClienteApi:
    """
    Chama POST /predict/lote com novas tentativas.

    Uma instância por worker (criada no setup do DoFn): a requests.Session
    reaproveita a conexão HTTPS entre os lotes, sem refazer o TLS a cada
    chamada. sessao, dormir e relogio podem ser trocados nos testes.
    """

    def __init__(
        self,
        url_base: str,
        token: str,
        timeout_s: float,
        tentativas: int,
        espera_inicial_s: float = ESPERA_INICIAL_S,
        sessao: Any = None,
        dormir: Callable[[float], None] = time.sleep,
        relogio: Callable[[], float] = time.perf_counter,
    ) -> None:
        if tentativas < 1:
            raise ValueError("tentativas precisa ser 1 ou mais")
        self._url = url_base.rstrip("/") + ROTA_LOTE
        self._cabecalhos = {"Authorization": f"Bearer {token}"}
        self._timeout_s = timeout_s
        self._tentativas = tentativas
        self._espera_inicial_s = espera_inicial_s
        self._sessao = sessao if sessao is not None else requests.Session()
        self._dormir = dormir
        self._relogio = relogio

    def _tentar(self, pedido) -> tuple[dict[str, Any] | None, str, bool]:
        """Uma tentativa: (resposta ou None, motivo da falha, se vale tentar de novo)."""
        try:
            resposta = self._sessao.post(self._url, json=pedido, headers=self._cabecalhos, timeout=self._timeout_s)
        except requests.Timeout:
            return None, "timeout", True
        except requests.ConnectionError as erro:
            return None, f"conexao:{type(erro).__name__}", True
        except requests.RequestException as erro:
            return None, f"requisicao:{type(erro).__name__}", False
        if resposta.status_code != HTTP_OK:
            return None, f"http_{resposta.status_code}", _falha_transitoria(resposta.status_code)
        try:
            corpo = resposta.json()
        except ValueError:
            return None, "resposta_nao_json", False
        if not isinstance(corpo, dict):
            return None, "resposta_nao_json", False
        return corpo, "", False

    def chamar_lote(self, focos: Sequence[dict[str, Any]]) -> ResultadoChamada:
        """Envia o lote e devolve a resposta, ou None com o motivo da última falha."""
        pedido = montar_pedido(focos)
        inicio = self._relogio()
        motivo = ""
        tentativa = 0
        for tentativa in range(1, self._tentativas + 1):
            corpo, motivo, transitoria = self._tentar(pedido)
            if corpo is not None:
                return ResultadoChamada(corpo, (self._relogio() - inicio) * 1000, tentativa)
            log.warning(
                "Lote de %d focos: tentativa %d de %d falhou (%s)", len(focos), tentativa, self._tentativas, motivo
            )
            if not transitoria or tentativa == self._tentativas:
                break
            self._dormir(self._espera_inicial_s * 2 ** (tentativa - 1))
        return ResultadoChamada(None, (self._relogio() - inicio) * 1000, tentativa, motivo)

    def fechar(self) -> None:
        """Encerra as conexões abertas (chamado no teardown do DoFn)."""
        self._sessao.close()

    def inferir(self, focos: Sequence[dict[str, Any]], agora=cleaning.agora_utc) -> tuple[list[dict], ResultadoChamada]:
        """Os focos com as colunas da inferência, e como foi a chamada (para os contadores)."""
        resultado = self.chamar_lote(focos)
        inferido_em = agora()
        if resultado.resposta is None:
            return marcar_falha(focos, inferido_em, resultado.latencia_ms), resultado
        return anexar_resposta(focos, resultado.resposta, inferido_em, resultado.latencia_ms), resultado


def ler_token_do_segredo(projeto: str, segredo: str) -> str:
    """Última versão do segredo no Secret Manager, lida com a conta de serviço do worker."""
    from google.cloud import secretmanager  # importado aqui para os testes não dependerem dele

    cliente = secretmanager.SecretManagerServiceClient()
    nome = f"projects/{projeto}/secrets/{segredo}/versions/latest"
    return cliente.access_secret_version(name=nome).payload.data.decode("utf-8").strip()
