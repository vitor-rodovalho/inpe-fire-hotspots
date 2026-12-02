-- =============================================================================
-- Operação: dias publicados no tópico de produção nas últimas 24 horas.
--
-- Alimenta as verificações de frescor e de taxa de falha (sql/ops/consultas/06 e 07),
-- que só fazem sentido para dias em processamento.
-- =============================================================================

SELECT ARRAY_AGG(DISTINCT dia IGNORE NULLS) AS dias
FROM `{{DATASET}}.ops_replays`
WHERE publicado_em >= TIMESTAMP_SUB(CURRENT_TIMESTAMP(), INTERVAL 24 HOUR)
  AND dag_run_id != 'carga_inicial';
