"""Latência da API em produção, lida dos logs: os lotes que o Dataflow mandou.

Cada requisição a /predict/lote grava uma linha de log em JSON
(app/registro.py) com o tamanho do lote, a contagem por status e o tempo
dentro da API. Este script lê essas linhas pelo gcloud, a partir de um
horário (o início do replay), e resume para o slide de desempenho:

  - quantos lotes e focos chegaram, e o tamanho médio de lote;
  - tempo dentro da API por lote, p50 e p95;
  - focos por status (ok, satelite_desconhecido, entrada_invalida).

Diferente do teste de carga, aqui os lotes são os de verdade, montados pelo
passo Inferir do Dataflow.

Uso:
    python3 api/latencia_producao.py --desde 2026-11-30T14:00:00Z
    python3 api/latencia_producao.py --desde 2026-11-30T14:00:00Z --ate 2026-11-30T15:00:00Z --gravar
"""

import argparse
import datetime as dt
import json
import os
import statistics
import subprocess
import sys
from pathlib import Path

from cliente_api import PROJECT_ID, SERVICO, gravar_secao

# =============================================================================
# Constantes
# =============================================================================
RAIZ_REPO = Path(__file__).resolve().parents[1]
ARQUIVO_EVIDENCIA = RAIZ_REPO / "docs" / "api_evidence.md"
ROTA_LOTE = "/predict/lote"
LIMITE_LINHAS = 20000  # Teto de linhas lidas do Cloud Logging por execução
STATUS = ("ok", "satelite_desconhecido", "entrada_invalida")
# =============================================================================


def percentil(valores: list[float], p: float) -> float:
    ordenados = sorted(valores)
    return ordenados[min(len(ordenados) - 1, round(p / 100 * (len(ordenados) - 1)))]


def ler_logs(desde: str, ate: str | None) -> list[dict]:
    filtro = (
        f'resource.type="cloud_run_revision" AND resource.labels.service_name="{SERVICO}" '
        f'AND jsonPayload.rota="{ROTA_LOTE}" AND jsonPayload.status=200 AND timestamp>="{desde}"'
    )
    if ate:
        filtro += f' AND timestamp<="{ate}"'
    comando = ["gcloud", "logging", "read", filtro, f"--project={PROJECT_ID}",
               f"--limit={LIMITE_LINHAS}", "--format=json"]  # fmt: skip
    saida = subprocess.run(comando, check=True, capture_output=True, text=True, shell=os.name == "nt").stdout
    return [registro["jsonPayload"] for registro in json.loads(saida or "[]")]


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--desde", required=True, help="início, em UTC (ex.: 2026-11-30T14:00:00Z)")
    parser.add_argument("--ate", help="fim, em UTC; padrão: agora")
    parser.add_argument("--gravar", action="store_true", help=f"grava o resultado em {ARQUIVO_EVIDENCIA.name}")
    args = parser.parse_args()

    lotes = ler_logs(args.desde, args.ate)
    if not lotes:
        sys.exit(f"Nenhum lote em {ROTA_LOTE} desde {args.desde}. O Dataflow já está chamando a API?")

    tamanhos = [int(lote["tamanho_lote"]) for lote in lotes]
    tempos = [float(lote["tempo_ms"]) for lote in lotes]
    por_status = {status: sum(int(lote.get(f"itens_{status}", 0)) for lote in lotes) for status in STATUS}
    total = sum(tamanhos)
    versoes = sorted({lote.get("versao_modelo", "?") for lote in lotes})

    resumo = [
        f"Lotes: {len(lotes)} | focos: {total} | tamanho médio: {statistics.mean(tamanhos):.0f} "
        f"(máximo {max(tamanhos)})",
        f"Tempo dentro da API por lote: p50 {statistics.median(tempos):.0f} ms, p95 {percentil(tempos, 95):.0f} ms, "
        f"máximo {max(tempos):.0f} ms",
        "Focos por status: " + ", ".join(f"{status} {qtd} ({qtd / total:.1%})" for status, qtd in por_status.items()),
        f"Versão do modelo: {', '.join(versoes)}",
    ]
    print("\n".join(resumo))
    if len(lotes) >= LIMITE_LINHAS:
        print(f"Aviso: chegou ao teto de {LIMITE_LINHAS} linhas; use --ate para um intervalo menor.")

    if args.gravar:
        agora = dt.datetime.now(dt.timezone.utc)
        linhas = [
            "## Em produção: lotes do Dataflow",
            "",
            f"Gerado por `api/latencia_producao.py` em {agora:%Y-%m-%d %H:%M} UTC, a partir dos logs da API "
            f"de {args.desde} até {args.ate or 'o momento da leitura'}.",
            "",
            "| Medida | Valor |",
            "|---|---|",
            f"| Lotes recebidos | {len(lotes)} |",
            f"| Focos pontuados | {total} |",
            f"| Tamanho médio de lote | {statistics.mean(tamanhos):.0f} (máximo {max(tamanhos)}) |",
            f"| Tempo dentro da API por lote | p50 {statistics.median(tempos):.0f} ms, "
            f"p95 {percentil(tempos, 95):.0f} ms |",
            *[f"| Focos `{status}` | {qtd} ({qtd / total:.1%}) |" for status, qtd in por_status.items()],
        ]
        gravar_secao(ARQUIVO_EVIDENCIA, "producao", linhas)
        print(f"\nResultado gravado em {ARQUIVO_EVIDENCIA.relative_to(RAIZ_REPO)}")


if __name__ == "__main__":
    main()
