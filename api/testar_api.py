"""Testa a API no ar (Cloud Run ou local) e grava as evidências para os slides.

  1. GET /health: a API responde e diz qual modelo carregou.
  2. Autenticação: /predict sem token ou com token errado devolve 401.
  3. Paridade (C5): envia os 50 focos de model/paridade.jsonl a POST /predict
     e compara com a probabilidade do ML.PREDICT do BigQuery até a 4ª casa.
  4. Contrato: entradas inválidas devolvem 422.
  5. Latência: tempo de cada chamada, medido aqui (inclui a rede).
  6. Lote (POST /predict/lote): os 50 focos de paridade num só lote, comparados
     ao BigQuery; um lote misto com os três status; 401 sem token; 422 para
     lote vazio e para mais de 500 focos.

Só usa a biblioteca padrão. O token vem de API_TOKEN, do config.local.env ou
do Secret Manager (api/cliente_api.py). Cada execução faz cerca de 65
requisições, dentro da cota gratuita do Cloud Run. Com --gravar, só a seção
"testes" de docs/api_evidence.md é reescrita (a do teste de carga fica).

Uso:
    python3 api/testar_api.py                       # URL do Cloud Run descoberta pelo gcloud
    python3 api/testar_api.py --gravar              # também grava docs/api_evidence.md
    python3 api/testar_api.py http://localhost:8080 # contêiner local
"""

import argparse
import datetime as dt
import json
import statistics
import sys
from pathlib import Path

from cliente_api import chamar, gravar_secao, ler_token, url_cloud_run

# =============================================================================
# Constantes
# =============================================================================
RAIZ_REPO = Path(__file__).resolve().parents[1]
ARQUIVO_PARIDADE = RAIZ_REPO / "model" / "paridade.jsonl"
ARQUIVO_EVIDENCIA = RAIZ_REPO / "docs" / "api_evidence.md"
TOLERANCIA = 5e-5 + 1e-9  # A API arredonda na 4ª casa

FOCO_VALIDO = {"satelite": "NOAA-20", "data_hora_gmt": "2026-10-14T18:42:00Z", "lat": -9.51, "lon": -56.20,
               "bioma": "Amazônia", "numero_dias_sem_chuva": 21, "precipitacao": 0.0, "risco_fogo": 0.97}  # fmt: skip
INVALIDOS = [
    ("satélite desconhecido", {"satelite": "SPUTNIK-1"}),
    ("risco de fogo acima de 1", {"risco_fogo": 1.5}),
    ("coordenada fora do Brasil", {"lat": 40.0}),
    ("bioma desconhecido", {"bioma": "Savana"}),
]
MAX_ITENS_LOTE = 500  # app/schemas.py
# Lote misto: o status esperado de cada item
LOTE_MISTO = [
    ("ok", FOCO_VALIDO),
    ("satelite_desconhecido", FOCO_VALIDO | {"satelite": "SPUTNIK-1"}),
    ("entrada_invalida", FOCO_VALIDO | {"lat": 40.0}),
    ("entrada_invalida", FOCO_VALIDO | {"bioma": "Savana"}),
]
# =============================================================================


def percentil(valores: list[float], p: float) -> float:
    ordenados = sorted(valores)
    return ordenados[min(len(ordenados) - 1, round(p / 100 * (len(ordenados) - 1)))]


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("url", nargs="?", help="URL base da API; sem ela, pergunta ao gcloud")
    parser.add_argument("--gravar", action="store_true", help=f"Grava o resultado em {ARQUIVO_EVIDENCIA.name}")
    parser.add_argument("--paridade", type=Path, default=ARQUIVO_PARIDADE, help="Arquivo de paridade")
    args = parser.parse_args()
    url = (args.url or url_cloud_run()).rstrip("/")
    token = ler_token()
    falhas = []

    status, saude, ms_primeira = chamar(f"{url}/health")
    if status != 200:
        sys.exit(f"ERRO: /health respondeu {status}: {saude}")
    print(f"1. /health em {ms_primeira:.0f} ms: modelo {saude['versao_modelo']}")

    sem_token, _, _ = chamar(f"{url}/predict", FOCO_VALIDO)
    token_errado, _, _ = chamar(f"{url}/predict", FOCO_VALIDO, token="token-errado")
    auth_ok = sem_token == 401 and token_errado == 401
    if not auth_ok:
        falhas.append(f"autenticação: sem token deu {sem_token} e token errado deu {token_errado}, esperado 401")
    if not token:
        falhas.append("token não encontrado (API_TOKEN, config.local.env ou Cloud Run)")
    print(f"2. Autenticação: sem token {sem_token}, token errado {token_errado} (esperado 401)")

    registros = [json.loads(linha) for linha in args.paridade.read_text(encoding="utf-8").splitlines() if linha]
    tempos, iguais, maior = [], 0, 0.0
    for registro in registros:
        status, resposta, ms = chamar(f"{url}/predict", registro["foco"], token)
        tempos.append(ms)
        if status != 200:
            falhas.append(f"paridade {registro['id']}: status {status} {resposta}")
            continue
        diferenca = abs(resposta["probabilidade_intenso"] - registro["prob_bigquery"])
        maior = max(maior, diferenca)
        if diferenca <= TOLERANCIA and resposta["intenso"] == registro["intenso_bigquery"]:
            iguais += 1
        else:
            falhas.append(f"paridade {registro['id']}: API {resposta} x BigQuery {registro['prob_bigquery']:.6f}")
    print(f"3. Paridade: {iguais} de {len(registros)} iguais ao BigQuery até a 4ª casa (maior diferença {maior:.1e})")

    erros_ok = 0
    for nome, alteracao in INVALIDOS:
        status, _, _ = chamar(f"{url}/predict", FOCO_VALIDO | alteracao, token)
        erros_ok += status == 422
        if status != 422:
            falhas.append(f"contrato: {nome} devolveu {status}, esperado 422")
    print(f"4. Contrato: {erros_ok} de {len(INVALIDOS)} entradas inválidas recusadas com 422")

    mediana, p95 = statistics.median(tempos), percentil(tempos, 95)
    print(f"5. Latência de /predict ({len(tempos)} chamadas): mediana {mediana:.0f} ms, p95 {p95:.0f} ms, "
          f"máximo {max(tempos):.0f} ms")

    # 6. Lote: a mesma paridade, mas com os 50 focos numa só requisição
    lote = [registro["foco"] | {"id": registro["id"]} for registro in registros]
    status, resposta, ms_lote = chamar(f"{url}/predict/lote", {"focos": lote}, token)
    iguais_lote, maior_lote = 0, 0.0
    if status != 200:
        falhas.append(f"lote de paridade: status {status} {resposta}")
    else:
        for registro, item in zip(registros, resposta["itens"]):
            if item["id"] != registro["id"] or item["status"] != "ok":
                falhas.append(f"lote de paridade {registro['id']}: {item}")
                continue
            diferenca = abs(item["probabilidade_intenso"] - registro["prob_bigquery"])
            maior_lote = max(maior_lote, diferenca)
            if diferenca <= TOLERANCIA and item["intenso"] == registro["intenso_bigquery"]:
                iguais_lote += 1
            else:
                falhas.append(f"lote de paridade {registro['id']}: API {item} x BigQuery {registro['prob_bigquery']:.6f}")

    misto = [foco | {"id": f"misto-{i}"} for i, (_, foco) in enumerate(LOTE_MISTO)]
    status, resposta, _ = chamar(f"{url}/predict/lote", {"focos": misto}, token)
    recebidos = [item["status"] for item in resposta.get("itens", [])] if status == 200 else []
    esperados = [esperado for esperado, _ in LOTE_MISTO]
    misto_ok = recebidos == esperados
    if not misto_ok:
        falhas.append(f"lote misto: status {status}, itens {recebidos}, esperado {esperados}")

    lote_sem_token, _, _ = chamar(f"{url}/predict/lote", {"focos": misto})
    lote_vazio, _, _ = chamar(f"{url}/predict/lote", {"focos": []}, token)
    lote_grande, _, _ = chamar(f"{url}/predict/lote", {"focos": [misto[0]] * (MAX_ITENS_LOTE + 1)}, token)
    if (lote_sem_token, lote_vazio, lote_grande) != (401, 422, 422):
        falhas.append(f"lote: sem token {lote_sem_token}, vazio {lote_vazio}, {MAX_ITENS_LOTE + 1} focos {lote_grande}")
    print(f"6. Lote: paridade {iguais_lote} de {len(registros)} numa só requisição de {ms_lote:.0f} ms "
          f"(maior diferença {maior_lote:.1e}); misto {'ok' if misto_ok else 'FALHOU'}; "
          f"sem token {lote_sem_token}, vazio {lote_vazio}, {MAX_ITENS_LOTE + 1} focos {lote_grande}")

    if args.gravar:
        gravar_secao(ARQUIVO_EVIDENCIA, "testes", [
            f"Gerado por `api/testar_api.py` em {dt.datetime.now(dt.timezone.utc):%Y-%m-%d %H:%M} UTC, "
            f"contra `{url}`.",
            "",
            "| Teste | Resultado |",
            "|---|---|",
            f"| Modelo carregado (`/health`) | `{saude['versao_modelo']}` |",
            f"| `/predict` sem token / com token errado | {sem_token} / {token_errado} (esperado 401) |",
            f"| Paridade com o `ML.PREDICT` (`model/paridade.jsonl`) | {iguais} de {len(registros)} iguais até a "
            f"4ª casa (maior diferença {maior:.1e}) |",
            f"| Entradas inválidas recusadas com 422 | {erros_ok} de {len(INVALIDOS)} |",
            f"| Primeira chamada (`/health`, pode incluir cold start) | {ms_primeira:.0f} ms |",
            f"| Latência de `/predict`, {len(tempos)} chamadas | mediana {mediana:.0f} ms, p95 {p95:.0f} ms, "
            f"máximo {max(tempos):.0f} ms |",
            f"| Paridade em `/predict/lote` (os {len(registros)} focos numa só requisição) | {iguais_lote} de "
            f"{len(registros)} iguais (maior diferença {maior_lote:.1e}), em {ms_lote:.0f} ms |",
            f"| Lote misto (ok, satélite desconhecido, coordenada e bioma inválidos) | "
            f"{'status certos item a item' if misto_ok else 'FALHOU'}: {', '.join(recebidos)} |",
            f"| Lote sem token / vazio / com {MAX_ITENS_LOTE + 1} focos | {lote_sem_token} / {lote_vazio} / "
            f"{lote_grande} (esperado 401 / 422 / 422) |",
            "",
            "A latência é medida no cliente, com a rede. O tempo dentro da API vem no cabeçalho "
            "`X-Tempo-Processamento-Ms` de cada resposta.",
        ])
        print(f"Evidências gravadas em {ARQUIVO_EVIDENCIA.relative_to(RAIZ_REPO)}")

    if falhas:
        print("\nFALHAS:\n  " + "\n  ".join(falhas))
        sys.exit(1)
    print("\nTudo certo.")


if __name__ == "__main__":
    main()
