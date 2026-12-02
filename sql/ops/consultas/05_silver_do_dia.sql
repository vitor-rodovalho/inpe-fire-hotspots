-- =============================================================================
-- Operação: quantos focos de um dia já chegaram na Silver de streaming.
--
-- A DAG focos_ingestao_diaria usa depois de publicar o dia: compara com as
-- linhas do arquivo no manifesto e espera chegar a INGESTAO_COBERTURA_MIN.
--
-- Parâmetro: @dia DATE
-- =============================================================================

SELECT
  COUNT(DISTINCT id) AS focos,
  MAX(ingerido_em) AS ultimo_ingerido_em
FROM `{{DATASET}}.silver_focos_streaming`
WHERE data_deteccao = @dia;
