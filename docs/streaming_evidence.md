# Evidências do streaming

Duas partes: a inferência no streaming do Trabalho Final, medida com a API real
num teste de 1000 focos, e as evidências do Trabalho 2 (sem a API no caminho),
geradas pelo notebook.

## Trabalho Final: inferência no streaming

### Como foi o teste

No modo de teste do Flex Template, que chama a API real sem tocar na produção:

- **Job:** `focos-streaming-teste` (id `2026-12-02_13_53_33-8099418157365359844`),
  iniciado por `bash pipeline/template_run.sh --teste` a partir de
  `gs://inpe-fire-hotspots-data/dataflow/templates/focos-streaming.json`
  (imagem `focos-streaming:0ca8fd8`).
- **Máquina:** 1 worker `n1-standard-2` com Streaming Engine.
- **Lotes:** até 200 focos ou 2 s de espera, o que vier primeiro. Timeout de
  10 s e 3 tentativas por lote.
- **Entrada:** 1000 focos de 15/10/2026 (00:00 a 01:30 GMT, 14 horários) e 19
  cópias inválidas, publicados em 11 s (95 focos/s) no tópico
  `focos-replay-teste` e lidos pela assinatura `focos-replay-teste-dataflow`.
- **Saída:** dataset `focos_teste`.
- **API:** serviço `api-foco-intenso` no Cloud Run, modelo `foco_intenso_v1`.

### Resultados

| Medida | Valor |
|---|---|
| Focos com previsão (`status_inferencia = 'ok'`) | 1000 de 1000 (100%) |
| Focos com `falha_api` | 0 |
| Agregados de 1 h em `gold_agregados_janela` | 2 janelas (00:00 e 01:00 de 15/10), com 13 e 11 estados: 583 + 417 = 1000 focos, 101 intensos pelo limiar de FRP da órbita |
| Mensagens inválidas em `streaming_erros` | 19 de 19: `risco_fogo_fora_da_faixa` (8), `coordenada_fora_do_brasil` (7), `json_invalido` (4) |
| Chamadas a `/predict/lote` | 206, com 4,9 focos por lote em média |
| Duração da chamada à API, p50 e p95 | 41,7 ms e 521,4 ms |
| Da limpeza no Dataflow (`ingerido_em`) até a previsão (`inferido_em`), p50 | 7,9 s |
| Da publicação (`publicado_em`) até a previsão (`inferido_em`), p50 e p95 | 13,8 s e 20,8 s |

Amostra das linhas gravadas na `silver_focos_streaming` (consulta C):

| Satélite | Estado | FRP | Probabilidade de intenso | Previsto intenso | Versão do modelo | Chamada (ms) |
|---|---|---|---|---|---|---|
| GOES-19 | MARANHÃO | 598,6 | 0,597 | sim | `foco_intenso_v1` | 26,4 |
| GOES-19 | MARANHÃO | 556,4 | 0,554 | sim | `foco_intenso_v1` | 30,2 |
| GOES-19 | PIAUÍ | 103,4 | 0,480 | não | `foco_intenso_v1` | 19,4 |
| GOES-19 | PARÁ | 161,5 | 0,167 | não | `foco_intenso_v1` | 19,4 |
| GOES-19 | PARÁ | 66,4 | 0,201 | não | `foco_intenso_v1` | 235,9 |
| GOES-19 | PARÁ | 28,6 | 0,176 | não | `foco_intenso_v1` | 51,3 |

### O que os números mostram

- **O caminho completo funciona com a API real.** Todo foco válido saiu com
  probabilidade, classe e versão do modelo, e toda mensagem inválida foi para
  `streaming_erros` com o motivo. Na amostra de 20 linhas da consulta C, os
  dois focos previstos como intensos são os de maior FRP real (556 e 599),
  embora o modelo não receba o FRP. Os outros 18 ficaram entre 0,09 e 0,48.
- **O ramo das janelas fecha a conta.** A `gold_agregados_janela`, que não
  passa pela API, somou os mesmos 1000 focos nas duas janelas de 1 h.
- **Uma requisição por lote, não por foco**: 206 chamadas para 1000 focos.
  Os lotes saíram pequenos (4,9 focos) porque o
  `GroupIntoBatches.WithShardedKey` do Beam monta um lote separado para cada
  thread do worker. Com 95 focos/s espalhados entre elas, cada lote fecha pelos
  2 s de espera antes de chegar a 200. Em ritmo maior, cada thread junta mais
  focos nos mesmos 2 s, e os lotes tendem a crescer.
- **A chamada à API é rápida dentro da região.** A mediana foi de 42 ms do
  Dataflow até a API, os dois em `us-central1`. No teste de carga de
  `docs/api_evidence.md`, feito do Brasil por proxy, a mesma rota levou 311 ms
  com lotes de 50 e 447 ms com lotes de 200 (mediana), quase tudo de rede.
  5% das chamadas passaram de 521 ms.
- **A maior parte da espera está fora da API.** Da publicação até a previsão
  foram 13,8 s na mediana, e a chamada em si é uma fração disso. Da limpeza no
  Dataflow (`ingerido_em`) até a previsão foram 7,9 s, que incluem as duas
  etapas com estado do pipeline (a deduplicação e a montagem dos lotes) e a
  chamada. O restante é o caminho da publicação até o Dataflow ler o foco, com
  o worker recém-ligado. No Trabalho 2, o replay de
  18 dias de uma vez teve mediana de 824 s, mas por fila, já que 1 worker não
  dava conta. Os dois números não medem a mesma situação.

### Limites do teste

- São 1000 focos em 11 s, não um dia inteiro. A vazão máxima de 1 worker não
  foi medida, porque o ritmo do teste foi o do replay. Os números de um dia
  completo saem do replay ponta a ponta no dataset `focos`, com
  `sql/demo/10_desempenho_inferencia.sql`.
- Sem `falha_api`, a recuperação pela DAG `focos_reinferencia` não foi
  exercitada neste teste.

### Como repetir

```
bash pipeline/template_run.sh --teste
#    esperar o job ficar "Running"
bash ingestion/run.sh replay_pubsub --inicio 2026-10-15 --max-mensagens 1000 \
  --intervalo-fixo 0.01 --fracao-invalidas 0.02 --topico focos-replay-teste
#    esperar uns 2 minutos e rodar as consultas A a D abaixo
bash pipeline/drain.sh --teste
#    depois do drain, a consulta E
```

```sql
-- A. Focos em cada status da inferência
SELECT status_inferencia, COUNT(*) AS focos,
       ROUND(100 * COUNT(*) / SUM(COUNT(*)) OVER (), 1) AS pct
FROM `inpe-fire-hotspots.focos_teste.silver_focos_streaming`
WHERE data_deteccao = DATE "2026-10-15"
GROUP BY status_inferencia
ORDER BY focos DESC;

-- B. Lotes e latências (todos os focos de um lote têm o mesmo inferido_em)
SELECT
  COUNT(*) AS focos,
  COUNT(DISTINCT inferido_em) AS lotes,
  ROUND(COUNT(*) / COUNT(DISTINCT inferido_em), 1) AS focos_por_lote,
  APPROX_QUANTILES(latencia_inferencia_ms, 100)[OFFSET(50)] AS chamada_api_p50_ms,
  APPROX_QUANTILES(latencia_inferencia_ms, 100)[OFFSET(95)] AS chamada_api_p95_ms,
  APPROX_QUANTILES(TIMESTAMP_DIFF(inferido_em, ingerido_em, MILLISECOND), 100)[OFFSET(50)] AS limpeza_ate_previsao_p50_ms,
  APPROX_QUANTILES(TIMESTAMP_DIFF(inferido_em, publicado_em, MILLISECOND), 100)[OFFSET(50)] AS publicado_ate_previsao_p50_ms,
  APPROX_QUANTILES(TIMESTAMP_DIFF(inferido_em, publicado_em, MILLISECOND), 100)[OFFSET(95)] AS publicado_ate_previsao_p95_ms
FROM `inpe-fire-hotspots.focos_teste.silver_focos_streaming`
WHERE data_deteccao = DATE "2026-10-15"
  AND status_inferencia IS NOT NULL;

-- C. Amostra das linhas gravadas
SELECT id, satelite, estado, frp, probabilidade_intenso, previsto_intenso,
       versao_modelo, status_inferencia, inferido_em, latencia_inferencia_ms
FROM `inpe-fire-hotspots.focos_teste.silver_focos_streaming`
WHERE data_deteccao = DATE "2026-10-15"
ORDER BY inferido_em DESC
LIMIT 20;

-- D. Mensagens rejeitadas no teste (troque o horário de início)
SELECT motivo, COUNT(*) AS mensagens
FROM `inpe-fire-hotspots.focos_teste.streaming_erros`
WHERE recebido_em >= TIMESTAMP "2026-12-02 21:50:00+00"
GROUP BY motivo
ORDER BY mensagens DESC;

-- E. Agregados de 1 h (depois do drain, que fecha as janelas; vale a gravação mais recente)
SELECT inicio_janela, COUNT(*) AS estados, SUM(qtd_focos) AS focos, SUM(qtd_intensos) AS intensos
FROM (
  SELECT * FROM `inpe-fire-hotspots.focos_teste.gold_agregados_janela`
  WHERE DATE(inicio_janela) = DATE "2026-10-15"
  QUALIFY ROW_NUMBER() OVER (PARTITION BY inicio_janela, estado ORDER BY calculado_em DESC) = 1
)
GROUP BY inicio_janela
ORDER BY inicio_janela;
```

## Trabalho 2: replay de outubro, sem a API

Gerado pelo notebook `notebooks/02_streaming_evidence.ipynb` em 20/10/2026 00:53 UTC, sobre o dataset `focos` a partir de 2026-10-01. As consultas estão em `sql/evidence/`.

### Gold x Silver
- 4.543 de 4.543 janelas batem (situação ok); focos: 625.215 na gold e 625.215 na Silver.
- Janelas fora de ok: nenhuma.
- Até 6 gravações por janela e estado (a janela é gravada de novo quando chegam focos atrasados; vale a mais recente).

### Valores ausentes
- 625.215 focos de 12 satélites; 3,7% sem FRP (23.211).
- Satélites que nunca trazem FRP: METOP-B, METOP-C, MSG-03.
- Outras colunas sem valor: risco de fogo (15.976), dias sem chuva (20.120), precipitação (12.669).

### Erros
- 12.623 mensagens rejeitadas (1,98% das mensagens lidas): json_invalido (4.239), risco_fogo_fora_da_faixa (4.199), coordenada_fora_do_brasil (4.185).
- São cópias estragadas de propósito pelo replay (--fracao-invalidas); o foco original segue para a Silver.

### Janelas de 1 hora
- Estado e dia com mais focos: PARÁ, 08/10/2026, com 20 janelas e 26.799 focos.
- Janelas pelo horário da detecção, calculadas entre 19/10 10:00 e 19/10 10:00 UTC, durante o replay.

### Latência (publicação no Pub/Sub até a gravação na Silver)
- Mediana 824,47 s, p95 2.633,39 s e máximo 3.242,11 s, em 625.215 focos.
- Mediana por minuto entre 17,71 s e 2.692,92 s, em 44 minutos de publicação (19/10 07:26 a 19/10 12:54 UTC).

Total lido pelo notebook: 0,09 GB.
Arquivos desta execução: `gs://inpe-fire-hotspots-data/evidencias/streaming/2026-10-20_005335/`.
