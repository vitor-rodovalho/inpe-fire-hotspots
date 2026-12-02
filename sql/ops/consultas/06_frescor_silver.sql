-- =============================================================================
-- Operação: frescor da Silver de streaming (verificação silver_frescor).
--
-- Um replay grava focos com a data de detecção do dia publicado, que pode ser
-- antiga. Por isso o frescor não olha os últimos dias de detecção: olha os
-- dias publicados recentemente (sql/ops/consultas/08), que a DAG passa em @dias. Um
-- parâmetro de array mantém o filtro de partição eficiente.
--
-- Parâmetro: @dias ARRAY<DATE>
-- =============================================================================

SELECT
  MAX(ingerido_em) AS ultimo_ingerido_em,
  COUNTIF(ingerido_em >= TIMESTAMP_SUB(CURRENT_TIMESTAMP(), INTERVAL 1 HOUR)) AS focos_ultima_hora
FROM `{{DATASET}}.silver_focos_streaming`
WHERE data_deteccao IN UNNEST(@dias);
