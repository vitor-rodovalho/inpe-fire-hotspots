"""Dublê da API de previsão, para testar o passo Inferir sem nuvem.

Segue o contrato de POST /predict/lote (manifesto, seção 7.2): mesmo token
Bearer, até 500 itens, um resultado por item na mesma ordem e os status ok,
satelite_desconhecido e entrada_invalida. Também responde GET /health.

A probabilidade é falsa: sai de um hash do id, então o mesmo foco recebe
sempre o mesmo valor, mas ela não tem relação nenhuma com o modelo. Serve para
testar o caminho dos dados, não a previsão.

Só usa a biblioteca padrão. O run_local.sh --offline sobe o dublê sozinho.

Uso:
  python3 pipeline/api_falsa.py --token token-local
  python3 pipeline/api_falsa.py --token token-local --taxa-falha 0.3   # 30% das requisições voltam 503
  python3 pipeline/api_falsa.py --token token-local --atraso-ms 150    # Simula a latência da API real
"""

import argparse
import hashlib
import json
import logging
import random
import signal
import threading
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from typing import Any

from focos_stream import cleaning, references
from focos_stream.inference import MAX_ITENS_LOTE, ROTA_LOTE

# =============================================================================
# Constantes
# =============================================================================
PORTA_PADRAO = 8765
REFERENCIAS_PADRAO = "pipeline/references_example.json"
VERSAO_MODELO_FALSA = "api_falsa_v1"  # Deixa claro na Silver que a previsão não veio do modelo
LIMIAR_DECISAO = 0.5
CASAS_DECIMAIS = 4
ROTA_SAUDE = "/health"
CABECALHO_TEMPO = "X-Tempo-Processamento-Ms"
BIOMAS = frozenset({"Amazônia", "Caatinga", "Cerrado", "Mata Atlântica", "Pampa", "Pantanal"})
# =============================================================================

log = logging.getLogger("api_falsa")


def probabilidade_falsa(id_foco) -> float:
    """Número entre 0 e 1 tirado do id: o mesmo foco recebe sempre o mesmo valor."""
    resumo = hashlib.sha256(str(id_foco).encode("utf-8")).hexdigest()
    return round(int(resumo[:8], 16) / 0xFFFFFFFF, CASAS_DECIMAIS)


def _numero(valor) -> float | None:
    if valor is None or (isinstance(valor, str) and not valor.strip()):
        return None
    numero = float(valor)
    return None if numero == cleaning.MARCADOR_INVALIDO_INPE else numero


def _motivo_entrada_invalida(item) -> str | None:
    """O primeiro problema da entrada, com as mesmas faixas da API real, ou None."""
    try:
        lat, lon = float(item["lat"]), float(item["lon"])
        risco = _numero(item.get("risco_fogo"))
        cleaning.para_data_hora(str(item["data_hora_gmt"]).removesuffix(" UTC").split(".")[0])
    except (KeyError, TypeError, ValueError, cleaning.FocoInvalidoError) as erro:
        return f"campo ausente ou com tipo errado: {erro}"
    if not (cleaning.LAT_MIN <= lat <= cleaning.LAT_MAX and cleaning.LON_MIN <= lon <= cleaning.LON_MAX):
        return "coordenada fora do Brasil"
    if risco is not None and not (cleaning.RISCO_FOGO_MIN <= risco <= cleaning.RISCO_FOGO_MAX):
        return "risco_fogo fora de 0 a 1"
    bioma = (item.get("bioma") or "").strip()
    if bioma and bioma not in BIOMAS:
        return f"bioma desconhecido: {bioma}"
    return None


def avaliar_item(item, satelites) -> dict[str, Any]:
    """Resultado de um item do lote, no formato de ItemPrevisao da API real."""
    id_foco = item.get("id")
    if id_foco is None or str(id_foco) == "":
        return {
            "id": None,
            "status": "entrada_invalida",
            "probabilidade_intenso": None,
            "intenso": None,
            "erro": "Item sem 'id'",
        }
    resultado = {"id": str(id_foco), "probabilidade_intenso": None, "intenso": None}
    motivo = _motivo_entrada_invalida(item)
    if motivo:
        return {**resultado, "status": "entrada_invalida", "erro": motivo}
    satelite = str(item.get("satelite") or "").strip()
    if satelite not in satelites:
        return {
            **resultado,
            "status": "satelite_desconhecido",
            "erro": f"Satélite fora da tabela satelites: {satelite}",
        }
    probabilidade = probabilidade_falsa(id_foco)
    return {
        **resultado,
        "status": "ok",
        "probabilidade_intenso": probabilidade,
        "intenso": probabilidade >= LIMIAR_DECISAO,
    }


def responder_lote(corpo, satelites) -> tuple[int, dict[str, Any]]:
    """(status HTTP, corpo da resposta). 422 só quando o corpo está malformado, como na API real."""
    focos = corpo.get("focos") if isinstance(corpo, dict) else None
    if not isinstance(focos, list) or not focos or len(focos) > MAX_ITENS_LOTE:
        return 422, {"detail": f"'focos' precisa ser uma lista de 1 a {MAX_ITENS_LOTE} itens"}
    if not all(isinstance(item, dict) for item in focos):
        return 422, {"detail": "Todo item de 'focos' precisa ser um objeto"}
    return 200, {"versao_modelo": VERSAO_MODELO_FALSA, "itens": [avaliar_item(item, satelites) for item in focos]}


class ServidorApiFalsa(ThreadingHTTPServer):
    """Servidor HTTP com a configuração do dublê e a contagem de requisições (usada nos testes)."""

    daemon_threads = True

    def __init__(self, porta, token, satelites, taxa_falha=0.0, atraso_ms=0.0, semente=None) -> None:
        super().__init__(("127.0.0.1", porta), _Tratador)
        self.token = token
        self.satelites = frozenset(satelites)
        self.taxa_falha = taxa_falha
        self.atraso_s = atraso_ms / 1000
        self.sorteio = random.Random(semente)
        self.tamanhos_dos_lotes = []  # Um item por requisição de lote respondida com 200
        self._trava = threading.Lock()

    @property
    def url(self) -> str:
        return f"http://127.0.0.1:{self.server_address[1]}"

    def sortear_falha(self) -> bool:
        with self._trava:
            return self.sorteio.random() < self.taxa_falha

    def registrar_lote(self, tamanho) -> None:
        with self._trava:
            self.tamanhos_dos_lotes.append(tamanho)


class _Tratador(BaseHTTPRequestHandler):
    server: ServidorApiFalsa

    def _responder(self, status, corpo, inicio=None) -> None:
        dados = json.dumps(corpo, ensure_ascii=False).encode("utf-8")
        self.send_response(status)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(dados)))
        if inicio is not None:
            self.send_header(CABECALHO_TEMPO, f"{(time.perf_counter() - inicio) * 1000:.1f}")
        self.end_headers()
        self.wfile.write(dados)

    def do_GET(self) -> None:
        if self.path == ROTA_SAUDE:
            self._responder(200, {"status": "ok", "versao_modelo": VERSAO_MODELO_FALSA})
        else:
            self._responder(404, {"detail": "Not Found"})

    def do_POST(self) -> None:
        inicio = time.perf_counter()
        tamanho = int(self.headers.get("Content-Length") or 0)
        bruto = self.rfile.read(tamanho)
        if self.path != ROTA_LOTE:
            self._responder(404, {"detail": "Not Found"})
            return
        if self.headers.get("Authorization") != f"Bearer {self.server.token}":
            self._responder(401, {"detail": "Token ausente ou inválido"})
            return
        if self.server.atraso_s:
            time.sleep(self.server.atraso_s)
        if self.server.sortear_falha():
            self._responder(503, {"detail": "Falha simulada pelo dublê (--taxa-falha)"})
            return
        try:
            corpo = json.loads(bruto or b"null")
        except ValueError:
            self._responder(422, {"detail": "Corpo não é JSON"})
            return
        status, resposta = responder_lote(corpo, self.server.satelites)
        if status == 200:
            self.server.registrar_lote(len(resposta["itens"]))
        self._responder(status, resposta, inicio)

    def log_message(self, formato, *argumentos) -> None:
        log.debug(formato, *argumentos)


def _parar_no_sigterm(numero_sinal, quadro) -> None:
    """O run_local.sh encerra o dublê com SIGTERM; sai pelo mesmo caminho do Ctrl+C."""
    raise KeyboardInterrupt


def main(argv=None) -> None:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--porta", type=int, default=PORTA_PADRAO)
    parser.add_argument("--token", required=True, help="token Bearer que o dublê aceita")
    parser.add_argument("--referencias", default=REFERENCIAS_PADRAO, help="JSON com a tabela satelites")
    parser.add_argument("--taxa-falha", type=float, default=0.0, help="fração das requisições respondida com 503")
    parser.add_argument("--atraso-ms", type=float, default=0.0, help="espera antes de responder cada lote")
    args = parser.parse_args(argv)

    satelites, _ = references.ler_de_arquivo(args.referencias)
    servidor = ServidorApiFalsa(args.porta, args.token, satelites, args.taxa_falha, args.atraso_ms)
    log.info(
        "Dublê da API em %s (%d satélites, taxa de falha %.0f%%)", servidor.url, len(satelites), args.taxa_falha * 100
    )
    signal.signal(signal.SIGTERM, _parar_no_sigterm)
    try:
        servidor.serve_forever()
    except KeyboardInterrupt:
        pass
    finally:
        log.info("Lotes respondidos: %d", len(servidor.tamanhos_dos_lotes))
        servidor.server_close()


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(name)s %(message)s")
    main()
