-- =============================================================================
-- Operação: focos de streaming que a DAG focos_reinferencia manda à API.
--
-- Versão para a Silver ainda sem as colunas de inferência (antes do
-- sql/streaming/04 da Frente A). Sem essas colunas, nenhum foco tem previsão,
-- então todo foco ainda ausente de inferencias_reprocessadas é candidato. É o
-- que permite recuperar os focos dos replays do Trabalho 2 sem esperar a
-- Frente A. A DAG troca sozinha para 05a quando as colunas aparecem.
--
-- Uma linha por id (o Pub/Sub pode entregar um foco duas vezes).
--
-- Parâmetro: @limite INT64, teto de focos por execução (REINFERENCIA_MAX_FOCOS).
-- =============================================================================

WITH silver AS (
  SELECT
    id, data_deteccao, satelite, data_hora_gmt, lat, lon, bioma,
    numero_dias_sem_chuva, precipitacao, risco_fogo
  FROM `{{DATASET}}.silver_focos_streaming`
  WHERE data_deteccao BETWEEN DATE '{{DATA_CORTE}}' AND CURRENT_DATE()
  QUALIFY ROW_NUMBER() OVER (PARTITION BY id ORDER BY ingerido_em) = 1
),
reprocessados AS (
  SELECT id
  FROM `{{DATASET}}.inferencias_reprocessadas`
  WHERE data_deteccao >= DATE '{{DATA_CORTE}}'
)
SELECT
  s.id, s.data_deteccao, s.satelite, s.data_hora_gmt, s.lat, s.lon, s.bioma,
  s.numero_dias_sem_chuva, s.precipitacao, s.risco_fogo
FROM silver AS s
LEFT JOIN reprocessados AS r USING (id)
WHERE r.id IS NULL
ORDER BY s.data_deteccao, s.id
LIMIT @limite;
