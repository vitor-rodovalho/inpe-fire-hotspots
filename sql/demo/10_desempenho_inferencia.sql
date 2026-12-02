-- Números do slide de desempenho do fluxo enriquecido, num período de
-- inferência (padrão: as últimas HORAS horas):
--   - latência ponta a ponta p50 e p95, de publicado_em até inferido_em;
--   - latência da chamada à API (por lote) p50 e p95;
--   - vazão média em focos por segundo, do primeiro ao último foco inferido;
--   - focos com falha_api e quantos a DAG focos_reinferencia já recuperou.
-- As mesmas medidas por minuto estão na vw_desempenho_inferencia.
--
-- Executar: bash sql/run_sql.sh sql/demo/10_desempenho_inferencia.sql

DECLARE HORAS INT64 DEFAULT 24;

WITH
inferidos AS (
  SELECT id, data_deteccao, status_inferencia, publicado_em, inferido_em, latencia_inferencia_ms
  FROM `{{DATASET}}.silver_focos_streaming`
  WHERE data_deteccao >= DATE '{{DATA_CORTE}}'
    AND inferido_em >= TIMESTAMP_SUB(CURRENT_TIMESTAMP(), INTERVAL HORAS HOUR)
),
recuperados AS (
  SELECT DISTINCT id, data_deteccao
  FROM `{{DATASET}}.inferencias_reprocessadas`
  WHERE data_deteccao >= DATE '{{DATA_CORTE}}'
)
SELECT
  COUNT(*) AS focos_inferidos,
  ROUND(APPROX_QUANTILES(TIMESTAMP_DIFF(inferido_em, publicado_em, MILLISECOND), 100)[OFFSET(50)] / 1000, 2)
    AS ponta_a_ponta_p50_s,
  ROUND(APPROX_QUANTILES(TIMESTAMP_DIFF(inferido_em, publicado_em, MILLISECOND), 100)[OFFSET(95)] / 1000, 2)
    AS ponta_a_ponta_p95_s,
  ROUND(APPROX_QUANTILES(latencia_inferencia_ms, 100)[OFFSET(50)], 1) AS api_lote_p50_ms,
  ROUND(APPROX_QUANTILES(latencia_inferencia_ms, 100)[OFFSET(95)], 1) AS api_lote_p95_ms,
  ROUND(SAFE_DIVIDE(COUNT(*), TIMESTAMP_DIFF(MAX(inferido_em), MIN(inferido_em), SECOND)), 1)
    AS vazao_focos_por_s,
  COUNTIF(status_inferencia = 'falha_api') AS focos_falha_api,
  ROUND(COUNTIF(status_inferencia = 'falha_api') / COUNT(*) * 100, 2) AS pct_falha_api,
  COUNTIF(status_inferencia = 'falha_api' AND r.id IS NOT NULL) AS falha_api_recuperados
FROM inferidos AS i
LEFT JOIN recuperados AS r USING (id, data_deteccao);
