-- =============================================================================
-- Colunas da inferência na silver_focos_streaming.
--
-- O passo Inferir do Dataflow chama a API (POST /predict/lote) e grava, junto
-- com cada foco, a previsão e como ela foi obtida.
--
-- ALTER TABLE e não CREATE OR REPLACE: a tabela já tem os focos dos replays
-- anteriores, que ficam com estas colunas nulas. status_inferencia nulo quer
-- dizer "ainda sem inferência", e a DAG focos_reinferencia cuida
-- desses focos. ADD COLUMN IF NOT EXISTS: rodar de novo não muda nada.
--
-- Roda depois de 01_silver_focos_streaming.sql (sql/streaming/*.sql já segue
-- essa ordem). Só acrescenta colunas que aceitam nulo, então não lê nem
-- reescreve nenhuma linha (custo zero) e o job do Dataflow, que
-- não manda essas colunas, continua gravando normalmente.
--
-- Executar:
--   DATASET_TESTE=focos_teste bash sql/run_sql.sh sql/streaming/01_silver_focos_streaming.sql sql/streaming/04_silver_colunas_inferencia.sql
--   bash sql/run_sql.sh sql/streaming/04_silver_colunas_inferencia.sql
-- =============================================================================

ALTER TABLE `{{DATASET}}.silver_focos_streaming`
  ADD COLUMN IF NOT EXISTS probabilidade_intenso FLOAT64
    OPTIONS (description = 'Probabilidade de o foco ser intenso, da API; nulo se status_inferencia não for ok'),
  ADD COLUMN IF NOT EXISTS previsto_intenso BOOL
    OPTIONS (description = 'Classe prevista pela API (limiar 0,5); nulo se status_inferencia não for ok'),
  ADD COLUMN IF NOT EXISTS versao_modelo STRING
    OPTIONS (description = 'Versão do modelo que respondeu, devolvida pela API'),
  ADD COLUMN IF NOT EXISTS status_inferencia STRING
    OPTIONS (description = 'ok, satelite_desconhecido, entrada_invalida ou falha_api; nulo = ainda sem inferência'),
  ADD COLUMN IF NOT EXISTS inferido_em TIMESTAMP
    OPTIONS (description = 'Quando a resposta da API (ou a última falha) chegou no Dataflow'),
  ADD COLUMN IF NOT EXISTS latencia_inferencia_ms FLOAT64
    OPTIONS (description = 'Duração da chamada do lote que levou este foco, somando as novas tentativas');
