-- =============================================================================
-- Operação: junta as previsões de uma execução da focos_reinferencia na tabela
-- inferencias_reprocessadas.
--
-- A DAG grava as respostas da API em inferencias_reprocessadas_lote (tabela de
-- passagem, recriada a cada execução por um load job) e roda este MERGE. Por
-- id: rodar de novo não duplica, e um foco que já está na tabela não muda.
--
-- Executar: a DAG roda; à mão, bash sql/run_sql.sh sql/ops/consultas/03_merge_inferencias.sql
-- =============================================================================

MERGE `{{DATASET}}.inferencias_reprocessadas` AS t
USING (
  SELECT *
  FROM `{{DATASET}}.inferencias_reprocessadas_lote`
  QUALIFY ROW_NUMBER() OVER (PARTITION BY id ORDER BY reprocessado_em DESC) = 1
) AS s
ON t.id = s.id
  AND t.data_deteccao = s.data_deteccao
  AND t.data_deteccao >= DATE '{{DATA_CORTE}}'
WHEN NOT MATCHED THEN
  INSERT (id, data_deteccao, probabilidade_intenso, previsto_intenso, versao_modelo, reprocessado_em, status_inferencia)
  VALUES (s.id, s.data_deteccao, s.probabilidade_intenso, s.previsto_intenso, s.versao_modelo, s.reprocessado_em,
          s.status_inferencia);
