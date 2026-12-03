-- =============================================================================
-- Operação: dias publicados no tópico de produção nas últimas 24 horas.
--
-- Alimenta as verificações de frescor e de taxa de falha (sql/ops/consultas/06 e 07),
-- que só fazem sentido para dias em processamento. fim_publicacao é quando a
-- última dessas publicações terminou: o frescor compara com ele o último foco
-- gravado na Silver, porque depois do fim do replay a Silver para, e é o esperado.
-- =============================================================================

SELECT
  ARRAY_AGG(DISTINCT dia IGNORE NULLS) AS dias,
  MAX(publicado_em) AS fim_publicacao
FROM `{{DATASET}}.ops_replays`
WHERE publicado_em >= TIMESTAMP_SUB(CURRENT_TIMESTAMP(), INTERVAL 24 HOUR)
  AND dag_run_id != 'carga_inicial';
