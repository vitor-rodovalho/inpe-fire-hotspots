-- =============================================================================
-- Operação: previsões recuperadas depois pela DAG focos_reinferencia.
--
-- Focos de streaming sem previsão (status_inferencia nulo, gravados antes do
-- Trabalho Final, ou 'falha_api') são mandados de novo ao /predict/lote, e o
-- resultado entra aqui por MERGE por id (sql/ops/consultas/03): rodar de novo não
-- duplica. A Silver nunca recebe UPDATE, porque o BigQuery recusa DML em
-- linhas que ainda estão no buffer de streaming.
--
-- A vw_previsoes (sql/gold/02, Frente D) junta as duas fontes: vale a previsão
-- da Silver e, na falta dela, a daqui (fonte_previsao = 'reinferencia').
--
-- status_inferencia (acréscimo ao manifesto): o status que a API devolveu para
-- o item (ok, satelite_desconhecido ou entrada_invalida). Guardar também os
-- que não são 'ok' impede que eles sejam reenviados todo dia. Eles ficam com a
-- probabilidade nula, e a vw_previsoes só usa linhas com probabilidade.
--
-- Particionada por data_deteccao, sem filtro obrigatório: o MERGE por id e a
-- junção da vw_previsoes ficam simples, e a tabela é pequena (um registro por
-- foco reprocessado). Mesmo assim, toda consulta do projeto filtra a partição.
--
-- Executar: bash sql/run_sql.sh sql/ops/03_inferencias_reprocessadas.sql
-- =============================================================================

CREATE TABLE IF NOT EXISTS `{{DATASET}}.inferencias_reprocessadas` (
  id STRING NOT NULL OPTIONS (description = 'id do foco na silver_focos_streaming'),
  data_deteccao DATE NOT NULL OPTIONS (description = 'Mesma data_deteccao da Silver (partição)'),
  probabilidade_intenso FLOAT64 OPTIONS (description = 'Da API; nulo se status_inferencia não for ok'),
  previsto_intenso BOOL OPTIONS (description = 'Da API (limiar 0,5); nulo se status_inferencia não for ok'),
  versao_modelo STRING OPTIONS (description = 'Da API'),
  reprocessado_em TIMESTAMP NOT NULL OPTIONS (description = 'Quando a resposta da API chegou'),
  status_inferencia STRING OPTIONS (description = 'ok, satelite_desconhecido ou entrada_invalida')
)
PARTITION BY data_deteccao
CLUSTER BY id
OPTIONS (description = 'Previsões recuperadas pela DAG focos_reinferencia (Frente C), por MERGE por id');

-- status_inferencia é acréscimo ao manifesto: entra também numa tabela criada
-- antes com o esquema do manifesto (como a do sql/teste/02_dados_final.sql)
ALTER TABLE `{{DATASET}}.inferencias_reprocessadas`
  ADD COLUMN IF NOT EXISTS status_inferencia STRING
    OPTIONS (description = 'ok, satelite_desconhecido ou entrada_invalida');

-- Conferência: focos reprocessados por status
SELECT status_inferencia, COUNT(*) AS focos, MAX(reprocessado_em) AS ultimo
FROM `{{DATASET}}.inferencias_reprocessadas`
WHERE data_deteccao >= DATE '{{DATA_CORTE}}'
GROUP BY status_inferencia
ORDER BY status_inferencia;
