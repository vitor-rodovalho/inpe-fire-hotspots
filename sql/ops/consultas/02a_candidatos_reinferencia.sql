-- =============================================================================
-- Operação: focos de streaming que a DAG focos_reinferencia manda à API.
--
-- Versão com as colunas de inferência na Silver (sql/streaming/04 da Frente A).
-- Candidato: status_inferencia nulo (gravado antes do Trabalho Final) ou
-- 'falha_api', e ainda ausente de inferencias_reprocessadas. Satélite
-- desconhecido e entrada inválida não são repetidos: a resposta seria a mesma.
--
-- O Pub/Sub pode entregar um foco duas vezes; fica uma linha por id, a de
-- melhor status (se alguma cópia já tem previsão, o foco não é candidato).
--
-- As colunas devolvidas são a entrada do /predict/lote mais data_deteccao.
-- Sem as colunas novas na Silver, a DAG usa 05b_candidatos_sem_colunas.sql.
--
-- Parâmetro: @limite INT64, teto de focos por execução (REINFERENCIA_MAX_FOCOS).
-- Executar à mão: troque @limite por um número e use SOMENTE_MOSTRAR=1 bash sql/run_sql.sh
-- =============================================================================

WITH silver AS (
  SELECT
    id, data_deteccao, satelite, data_hora_gmt, lat, lon, bioma,
    numero_dias_sem_chuva, precipitacao, risco_fogo, status_inferencia
  FROM `{{DATASET}}.silver_focos_streaming`
  WHERE data_deteccao BETWEEN DATE '{{DATA_CORTE}}' AND CURRENT_DATE()
  QUALIFY ROW_NUMBER() OVER (
    PARTITION BY id
    -- ok primeiro; depois os outros status da API; por último falha_api e nulo
    ORDER BY CASE
      WHEN status_inferencia = 'ok' THEN 0
      WHEN status_inferencia IS NULL THEN 3
      WHEN status_inferencia = 'falha_api' THEN 2
      ELSE 1
    END, ingerido_em
  ) = 1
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
  AND (s.status_inferencia IS NULL OR s.status_inferencia = 'falha_api')
ORDER BY s.data_deteccao, s.id
LIMIT @limite;
