-- =============================================================================
-- Operação: fração de focos com status_inferencia = 'falha_api' gravados na
-- última hora (verificação taxa_falha_api).
--
-- Só roda quando a Silver já tem as colunas de inferência (sql/streaming/04 da
-- Frente A); antes disso, a DAG registra a verificação como ok, com o motivo.
-- Os dias vêm de sql/ops/consultas/08, pelo mesmo motivo de sql/ops/consultas/06.
--
-- Parâmetro: @dias ARRAY<DATE>
-- =============================================================================

SELECT
  COUNT(*) AS focos,
  COUNTIF(status_inferencia = 'falha_api') AS falhas
FROM `{{DATASET}}.silver_focos_streaming`
WHERE data_deteccao IN UNNEST(@dias)
  AND ingerido_em >= TIMESTAMP_SUB(CURRENT_TIMESTAMP(), INTERVAL 1 HOUR);
