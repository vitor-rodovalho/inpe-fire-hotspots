"""Teste de carga de POST /predict/lote: latência por tamanho de lote.

O resultado define o tamanho de lote que o Dataflow usa (API_TAMANHO_LOTE) e
a --concurrency e as --max-instances do serviço (config.env).

Para cada tamanho (padrão 50, 200 e 500), manda N lotes (padrão 20), com
--paralelas requisições ao mesmo tempo (1 = um worker do Dataflow; 4 simula
mais de um). Os focos vêm de model/paridade.jsonl, repetidos com ids únicos e
uma pequena variação de posição, para não serem lotes idênticos.

Mede, por tamanho:
  - latência no cliente (com a rede), p50 e p95;
  - tempo dentro da API (cabeçalho X-Tempo-Processamento-Ms), p50 e p95;
  - vazão, em focos por segundo.
Antes de medir, faz um aquecimento (não entra na conta), para o cold start não
contaminar o p95. Confere que cada resposta trouxe um item "ok" por foco.

Custo: 3 tamanhos x 20 lotes = 60 requisições por rodada, na cota gratuita.

Uso:
    python3 api/teste_carga.py                                 # Cloud Run, descoberto pelo gcloud
    python3 api/teste_carga.py --paralelas 4 --gravar          # grava em docs/api_evidence.md
    python3 api/teste_carga.py http://localhost:8080 --requisicoes 5
"""

import argparse
import concurrent.futures
import datetime as dt
import json
import statistics
import sys
import time
from pathlib import Path

from cliente_api import chamar_detalhado, gravar_secao, ler_token, url_cloud_run

# =============================================================================
# Constantes
# =============================================================================
RAIZ_REPO = Path(__file__).resolve().parents[1]
ARQUIVO_PARIDADE = RAIZ_REPO / "model" / "paridade.jsonl"
ARQUIVO_EVIDENCIA = RAIZ_REPO / "docs" / "api_evidence.md"
CABECALHO_TEMPO = "x-tempo-processamento-ms"  # Em minúsculas, como chamar_detalhado devolve
TAMANHOS_PADRAO = [50, 200, 500]
REQUISICOES_PADRAO = 20
PARALELAS_PADRAO = 1
AQUECIMENTO = 3  # Lotes enviados antes de medir
DESLOCAMENTO_GRAUS = 0.001  # Variação de posição entre as cópias de um mesmo foco
# =============================================================================


def percentil(valores: list[float], p: float) -> float:
    ordenados = sorted(valores)
    return ordenados[min(len(ordenados) - 1, round(p / 100 * (len(ordenados) - 1)))]


def montar_lote(focos_base: list[dict], tamanho: int, rodada: int) -> list[dict]:
    """Lote de `tamanho` focos com ids únicos, repetindo os focos base com uma pequena variação."""
    lote = []
    for i in range(tamanho):
        foco = dict(focos_base[i % len(focos_base)])
        foco["id"] = f"carga-{rodada}-{i}"
        foco["lat"] = foco["lat"] + (i // len(focos_base)) * DESLOCAMENTO_GRAUS
        lote.append(foco)
    return lote


def medir_tamanho(url: str, token: str, focos_base: list[dict], tamanho: int, requisicoes: int, paralelas: int):
    """Manda `requisicoes` lotes de `tamanho` focos e devolve as medidas e os erros."""

    def enviar(rodada: int):
        lote = montar_lote(focos_base, tamanho, rodada)
        status, corpo, ms, cabecalhos = chamar_detalhado(f"{url}/predict/lote", {"focos": lote}, token)
        if status != 200:
            return ms, None, f"status {status}: {str(corpo)[:200]}"
        nao_ok = [item for item in corpo["itens"] if item["status"] != "ok"]
        if len(corpo["itens"]) != tamanho or nao_ok:
            return ms, None, f"{len(corpo['itens'])} itens, {len(nao_ok)} fora de 'ok'"
        return ms, float(cabecalhos.get(CABECALHO_TEMPO, "nan")), None

    inicio = time.perf_counter()
    with concurrent.futures.ThreadPoolExecutor(max_workers=paralelas) as executor:
        resultados = list(executor.map(enviar, range(requisicoes)))
    duracao_s = time.perf_counter() - inicio

    cliente = [ms for ms, _, erro in resultados if erro is None]
    servidor = [ms for _, ms, erro in resultados if erro is None]
    erros = [erro for _, _, erro in resultados if erro is not None]
    if not cliente:
        return None, erros
    return {
        "tamanho": tamanho,
        "requisicoes": len(cliente),
        "cliente_p50": statistics.median(cliente),
        "cliente_p95": percentil(cliente, 95),
        "servidor_p50": statistics.median(servidor),
        "servidor_p95": percentil(servidor, 95),
        "focos_por_s": len(cliente) * tamanho / duracao_s,
    }, erros


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("url", nargs="?", help="URL base da API; sem ela, pergunta ao gcloud")
    parser.add_argument("--tamanhos", type=int, nargs="+", default=TAMANHOS_PADRAO, help="tamanhos de lote")
    parser.add_argument("--requisicoes", type=int, default=REQUISICOES_PADRAO, help="lotes por tamanho")
    parser.add_argument("--paralelas", type=int, default=PARALELAS_PADRAO, help="requisições ao mesmo tempo")
    parser.add_argument("--gravar", action="store_true", help=f"grava o resultado em {ARQUIVO_EVIDENCIA.name}")
    args = parser.parse_args()
    url = (args.url or url_cloud_run()).rstrip("/")
    token = ler_token()

    focos_base = [json.loads(linha)["foco"] for linha in ARQUIVO_PARIDADE.read_text(encoding="utf-8").splitlines()]
    print(f"Aquecendo {url} ({AQUECIMENTO} lotes)")
    for rodada in range(AQUECIMENTO):
        status, corpo, ms, _ = chamar_detalhado(
            f"{url}/predict/lote", {"focos": montar_lote(focos_base, 10, -rodada - 1)}, token
        )
        if status != 200:
            sys.exit(f"ERRO: o aquecimento recebeu {status}: {corpo}")
    print(f"  último aquecimento: {ms:.0f} ms")

    medidas, falhas = [], []
    print(f"\n{args.requisicoes} lotes por tamanho, {args.paralelas} por vez")
    print(f"{'lote':>6} | {'cliente p50':>11} | {'cliente p95':>11} | {'API p50':>8} | {'API p95':>8} | {'focos/s':>8}")
    for tamanho in args.tamanhos:
        medida, erros = medir_tamanho(url, token, focos_base, tamanho, args.requisicoes, args.paralelas)
        falhas += [f"lote de {tamanho}: {erro}" for erro in erros]
        if medida is None:
            print(f"{tamanho:>6} | sem resposta válida")
            continue
        medidas.append(medida)
        print(
            f"{tamanho:>6} | {medida['cliente_p50']:>8.0f} ms | {medida['cliente_p95']:>8.0f} ms | "
            f"{medida['servidor_p50']:>5.0f} ms | {medida['servidor_p95']:>5.0f} ms | {medida['focos_por_s']:>8.0f}"
        )

    if args.gravar and medidas:
        linhas = [
            f"## Carga de `/predict/lote`, {args.paralelas} requisição(ões) por vez",
            "",
            f"Gerado por `api/teste_carga.py` em {dt.datetime.now(dt.timezone.utc):%Y-%m-%d %H:%M} UTC, contra "
            f"`{url}`: {args.requisicoes} lotes por tamanho, depois de {AQUECIMENTO} lotes de aquecimento.",
            "",
            "| Focos no lote | Cliente p50 | Cliente p95 | Dentro da API p50 | Dentro da API p95 | Focos por segundo |",
            "|---|---|---|---|---|---|",
            *[
                f"| {m['tamanho']} | {m['cliente_p50']:.0f} ms | {m['cliente_p95']:.0f} ms | {m['servidor_p50']:.0f} ms "
                f"| {m['servidor_p95']:.0f} ms | {m['focos_por_s']:.0f} |"
                for m in medidas
            ],
            "",
            "Cliente: tempo total da chamada, com a rede. Dentro da API: cabeçalho `X-Tempo-Processamento-Ms`.",
        ]
        gravar_secao(ARQUIVO_EVIDENCIA, f"carga-{args.paralelas}", linhas)
        print(f"\nResultado gravado em {ARQUIVO_EVIDENCIA.relative_to(RAIZ_REPO)}")

    if falhas:
        print("\nFALHAS:\n  " + "\n  ".join(falhas[:20]))
        sys.exit(1)


if __name__ == "__main__":
    main()
