-- =============================================================================
-- Operação: quantas das colunas de inferência já existem na Silver de streaming.
--
-- 6 = a Frente A já rodou sql/streaming/04 e as DAGs usam a versão completa
-- (taxa de falha, candidatos por status). Menos que 6 = ainda não.
-- =============================================================================

SELECT COUNT(*) AS colunas
FROM `{{DATASET}}.INFORMATION_SCHEMA.COLUMNS`
WHERE table_name = 'silver_focos_streaming'
  AND column_name IN (
    'probabilidade_intenso', 'previsto_intenso', 'versao_modelo',
    'status_inferencia', 'inferido_em', 'latencia_inferencia_ms'
  );
