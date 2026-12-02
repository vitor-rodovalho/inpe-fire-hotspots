-- =============================================================================
-- Operação: registra em ops_replays um dia publicado pela DAG de ingestão.
--
-- Roda mesmo quando o replay falhou no meio (resultado = 'falha'): repetir o
-- dia duplicaria a parte já publicada. MERGE por dia: rodar de novo atualiza
-- a mesma linha em vez de duplicar.
--
-- Parâmetros: @dia DATE, @mensagens INT64, @dag_run_id STRING, @resultado STRING
-- =============================================================================

MERGE `{{DATASET}}.ops_replays` AS r
USING (
  SELECT @dia AS dia, @mensagens AS mensagens, CURRENT_TIMESTAMP() AS publicado_em,
         @dag_run_id AS dag_run_id, @resultado AS resultado
) AS s
ON r.dia = s.dia
WHEN MATCHED THEN
  UPDATE SET mensagens = s.mensagens, publicado_em = s.publicado_em, dag_run_id = s.dag_run_id, resultado = s.resultado
WHEN NOT MATCHED THEN
  INSERT (dia, mensagens, publicado_em, dag_run_id, resultado)
  VALUES (s.dia, s.mensagens, s.publicado_em, s.dag_run_id, s.resultado);
