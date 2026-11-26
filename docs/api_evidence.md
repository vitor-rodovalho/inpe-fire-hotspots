# Evidências da API

Cada seção é gravada por um script de `api/` com `--gravar`, que reescreve só
a própria seção:

| Seção | Script | O que mede |
|---|---|---|
| Testes | `api/testar_api.py` | Token, paridade com o `ML.PREDICT` (avulso e em lote), erros de contrato e latência avulsa |
| Carga | `api/teste_carga.py` | Latência de `/predict/lote` com lotes de 50, 200 e 500 |
| Produção | `api/latencia_producao.py` | Lotes que o Dataflow mandou de verdade, lidos dos logs |

<!-- inicio:testes -->
Gerado por `api/testar_api.py` em 2026-11-01 01:08 UTC, contra `https://api-foco-intenso-21360820866.us-central1.run.app` (Trabalho 2, antes do `/predict/lote`).

| Teste | Resultado |
|---|---|
| Modelo carregado (`/health`) | `foco_intenso_v1` |
| `/predict` sem token / com token errado | 401 / 401 (esperado 401) |
| Paridade com o `ML.PREDICT` (`model/paridade.jsonl`) | 50 de 50 iguais até a 4ª casa (maior diferença 5.0e-05) |
| Entradas inválidas recusadas com 422 | 4 de 4 |
| Primeira chamada (`/health`, pode incluir cold start) | 109 ms |
| Latência de `/predict`, 50 chamadas | mediana 134 ms, p95 217 ms, máximo 245 ms |

A latência é medida no cliente, com a rede. O tempo dentro da API vem no cabeçalho `X-Tempo-Processamento-Ms` de cada resposta.
<!-- fim:testes -->

<!-- inicio:carga-1 -->
## Carga de `/predict/lote`, 1 requisição(ões) por vez

Gerado por `api/teste_carga.py` em 2026-11-26 18:59 UTC, contra o serviço de teste `api-foco-intenso-teste` (mesma imagem, modelo `foco_intenso_v1` e configuração da produção), acessado por `gcloud run services proxy` a partir do Brasil: 20 lotes por tamanho, depois de 3 lotes de aquecimento.

| Focos no lote | Cliente p50 | Cliente p95 | Dentro da API p50 | Dentro da API p95 | Focos por segundo |
|---|---|---|---|---|---|
| 50 | 311 ms | 430 ms | 8 ms | 9 ms | 153 |
| 200 | 447 ms | 526 ms | 15 ms | 21 ms | 439 |
| 500 | 674 ms | 817 ms | 29 ms | 33 ms | 699 |

Cliente: tempo total da chamada, com a rede (aqui inclui o proxy e o trajeto Brasil até us-central1; o Dataflow roda na mesma região da API). Dentro da API: cabeçalho `X-Tempo-Processamento-Ms`.
<!-- fim:carga-1 -->

<!-- inicio:carga-4 -->
## Carga de `/predict/lote`, 4 requisição(ões) por vez

Gerado por `api/teste_carga.py` em 2026-11-26 18:59 UTC, contra o serviço de teste `api-foco-intenso-teste` (mesma imagem, modelo `foco_intenso_v1` e configuração da produção), acessado por `gcloud run services proxy` a partir do Brasil: 20 lotes por tamanho, depois de 3 lotes de aquecimento.

| Focos no lote | Cliente p50 | Cliente p95 | Dentro da API p50 | Dentro da API p95 | Focos por segundo |
|---|---|---|---|---|---|
| 50 | 273 ms | 411 ms | 9 ms | 24 ms | 650 |
| 200 | 441 ms | 643 ms | 15 ms | 23 ms | 1656 |
| 500 | 590 ms | 826 ms | 27 ms | 39 ms | 3030 |

Cliente: tempo total da chamada, com a rede (aqui inclui o proxy e o trajeto Brasil até us-central1; o Dataflow roda na mesma região da API). Dentro da API: cabeçalho `X-Tempo-Processamento-Ms`.
<!-- fim:carga-4 -->
