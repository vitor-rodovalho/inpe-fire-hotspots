-- =============================================================================
-- Desempenho da inferência no streaming, por minuto em que a resposta da API
-- chegou ao Dataflow (inferido_em):
--
--   latencia_ponta_s_p50, _p95  publicado_em (replay publica no Pub/Sub) até
--                               inferido_em (a previsão chega ao Dataflow)
--   latencia_api_ms_p50, _p95   latencia_inferencia_ms: duração da chamada do
--                               lote que levou o foco a POST /predict/lote
--   taxa_falha_api              focos com 'falha_api' sobre os que passaram
--                               pelo Inferir
--
-- satelite_desconhecido e entrada_invalida não contam como falha: a API
-- respondeu, e foi o foco que ela recusou. Focos sem status (gravados antes do
-- Trabalho Final) não passaram pelo Inferir e ficam fora.
--
-- Cada linha da Silver conta uma vez, sem a deduplicação das outras views:
-- aqui o que se mede é o trabalho do pipeline, e um foco repetido pelo Pub/Sub
-- também passou pela API. Os percentis são aproximados (APPROX_QUANTILES), e
-- a latência da API, que é a do lote, pesa mais nos lotes grandes.
--
-- Executar: bash sql/run_sql.sh sql/gold/06_vw_desempenho_inferencia.sql
-- =============================================================================

CREATE OR REPLACE VIEW `{{DATASET}}.vw_desempenho_inferencia`
OPTIONS (description = 'Por minuto de inferência: latência ponta a ponta, latência da API e taxa de falha_api')
AS
SELECT
  TIMESTAMP_TRUNC(inferido_em, MINUTE) AS minuto,
  COUNT(*) AS qtd_focos,
  COUNTIF(status_inferencia = 'ok') AS qtd_ok,
  COUNTIF(status_inferencia = 'falha_api') AS qtd_falha_api,
  COUNTIF(status_inferencia IN ('satelite_desconhecido', 'entrada_invalida')) AS qtd_recusados_api,
  COUNTIF(status_inferencia = 'falha_api') / COUNT(*) AS taxa_falha_api,
  APPROX_QUANTILES(TIMESTAMP_DIFF(inferido_em, publicado_em, MILLISECOND) / 1000, 100)[OFFSET(50)]
    AS latencia_ponta_s_p50,
  APPROX_QUANTILES(TIMESTAMP_DIFF(inferido_em, publicado_em, MILLISECOND) / 1000, 100)[OFFSET(95)]
    AS latencia_ponta_s_p95,
  APPROX_QUANTILES(latencia_inferencia_ms, 100)[OFFSET(50)] AS latencia_api_ms_p50,
  APPROX_QUANTILES(latencia_inferencia_ms, 100)[OFFSET(95)] AS latencia_api_ms_p95
FROM `{{DATASET}}.silver_focos_streaming`
WHERE data_deteccao >= DATE '{{DATA_CORTE}}'
  AND status_inferencia IS NOT NULL
GROUP BY minuto;
