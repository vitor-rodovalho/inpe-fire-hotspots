-- =============================================================================
-- Operação: histórico das verificações de saúde do ecossistema.
--
-- Uma linha por verificação por execução. Quem grava:
--   - DAG focos_saude, a cada 15 min: api_health, dataflow_estado, pubsub_fila,
--     silver_frescor, taxa_falha_api, job_download, job_replay;
--   - DAG focos_reprocessamento_batch, uma vez por mês: conciliacao_streaming.
-- O significado e a unidade de "valor" de cada verificação estão em
-- docs/contracts.md (seção Operação).
--
-- status: 'ok', 'alerta' ou 'falha'. O e-mail de alerta só sai quando o
-- status de uma verificação muda em relação à última linha dela.
--
-- Particionada por dia com filtro obrigatório. A última linha de cada
-- verificação sai de sql/ops/consultas/04_ultimo_status_saude.sql (a vw_saude_atual,
-- sql/gold/07 da Frente D, faz o mesmo e acrescenta o atraso).
--
-- CREATE TABLE IF NOT EXISTS: rodar de novo nunca apaga o histórico.
--
-- Executar: bash sql/run_sql.sh sql/ops/01_ops_saude.sql
-- =============================================================================

CREATE TABLE IF NOT EXISTS `{{DATASET}}.ops_saude` (
  verificacao STRING NOT NULL OPTIONS (description = 'Nome da verificação (docs/contracts.md, seção Operação)'),
  status STRING NOT NULL OPTIONS (description = 'ok, alerta ou falha'),
  valor FLOAT64 OPTIONS (description = 'Medida da verificação; a unidade depende da verificação'),
  detalhe STRING OPTIONS (description = 'Explicação legível ou JSON com os números da verificação'),
  dag_run_id STRING OPTIONS (description = 'Execução do Airflow que gravou a linha'),
  verificado_em TIMESTAMP NOT NULL OPTIONS (description = 'Instante da verificação (UTC)')
)
PARTITION BY DATE(verificado_em)
CLUSTER BY verificacao
OPTIONS (
  require_partition_filter = TRUE,
  description = 'Histórico das verificações de saúde gravadas pelo Airflow (Frente C)'
);

-- Conferência: verificações gravadas nos últimos 2 dias
SELECT verificacao, status, COUNT(*) AS linhas, MAX(verificado_em) AS ultima
FROM `{{DATASET}}.ops_saude`
WHERE DATE(verificado_em) >= DATE_SUB(CURRENT_DATE(), INTERVAL 2 DAY)
GROUP BY verificacao, status
ORDER BY verificacao, status;
