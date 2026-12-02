-- =============================================================================
-- Saúde do ecossistema agora: a última linha de cada verificação gravada pela
-- DAG focos_saude (e pela focos_reprocessamento_batch, na conciliacao_streaming)
-- em ops_saude, com há quantos minutos ela rodou.
--
-- atrasada = TRUE quando a última verificação tem mais de MINUTOS_ATRASO
-- minutos. A focos_saude roda a cada 15 min, então uma verificação parada há
-- mais de 30 min quer dizer que o Airflow parou de rodar, mesmo que o último
-- status tenha sido 'ok'. A conciliacao_streaming é mensal e nunca conta como
-- atrasada.
--
-- Lê só os últimos DIAS_HISTORICO dias de ops_saude (partição por
-- DATE(verificado_em)): uma verificação sem linha nesse período some da view.
--
-- Executar: bash sql/run_sql.sh sql/gold/07_vw_saude_atual.sql
-- =============================================================================

CREATE OR REPLACE VIEW `{{DATASET}}.vw_saude_atual`
OPTIONS (description = 'Última linha de cada verificação de ops_saude, com o atraso em minutos')
AS
SELECT
  verificacao,
  status,
  valor,
  detalhe,
  dag_run_id,
  verificado_em,
  TIMESTAMP_DIFF(CURRENT_TIMESTAMP(), verificado_em, MINUTE) AS minutos_desde,
  verificacao != 'conciliacao_streaming'
    AND TIMESTAMP_DIFF(CURRENT_TIMESTAMP(), verificado_em, MINUTE) > 30 AS atrasada   -- MINUTOS_ATRASO
FROM `{{DATASET}}.ops_saude`
WHERE DATE(verificado_em) >= DATE_SUB(CURRENT_DATE(), INTERVAL 7 DAY)                 -- DIAS_HISTORICO
QUALIFY ROW_NUMBER() OVER (PARTITION BY verificacao ORDER BY verificado_em DESC) = 1;
