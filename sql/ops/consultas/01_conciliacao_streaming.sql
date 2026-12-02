-- =============================================================================
-- Operação: concilia o arquivo mensal oficial do INPE com a Silver de streaming.
--
-- Para cada dia do mês que foi publicado no tópico (ops_replays), compara os
-- focos do arquivo mensal (Bronze) com os que o streaming gravou na Silver e
-- grava uma linha em ops_saude (verificacao = 'conciliacao_streaming'):
--   valor   = cobertura média (focos na Silver / focos no arquivo oficial)
--   status  = pela pior cobertura de um dia: ok, alerta ou falha
--   detalhe = JSON com a contagem de cada dia
--
-- A comparação é por contagem de ids distintos em cada lado, e não por id:
-- assim ela vale mesmo que o INPE mude os ids entre o arquivo diário e o
-- mensal. Dias que não foram publicados ficam de fora (não são falha).
--
-- Parâmetros (a DAG focos_reprocessamento_batch passa):
--   @mes         DATE   1º dia do mês conferido
--   @dag_run_id  STRING execução do Airflow
--
-- Executar à mão:
--   bq query --use_legacy_sql=false --parameter=mes:DATE:2026-10-01 \
--     --parameter=dag_run_id:STRING:manual "$(SOMENTE_MOSTRAR=1 bash sql/run_sql.sh sql/ops/consultas/01_conciliacao_streaming.sql | tail -n +3)"
-- =============================================================================

DECLARE COBERTURA_OK FLOAT64 DEFAULT 0.95;      -- Pior dia com pelo menos isso: ok
DECLARE COBERTURA_ALERTA FLOAT64 DEFAULT 0.80;  -- Entre isso e COBERTURA_OK: alerta; abaixo: falha

INSERT INTO `{{DATASET}}.ops_saude` (verificacao, status, valor, detalhe, dag_run_id, verificado_em)
WITH oficial AS (
  SELECT
    DATE(COALESCE(
      SAFE.PARSE_TIMESTAMP('%Y-%m-%d %H:%M:%S', TRIM(data_hora_gmt)),
      SAFE.PARSE_TIMESTAMP('%Y-%m-%dT%H:%M:%SZ', TRIM(data_hora_gmt)),
      SAFE.PARSE_TIMESTAMP('%Y-%m-%dT%H:%M:%S', TRIM(data_hora_gmt)),
      SAFE.PARSE_TIMESTAMP('%Y/%m/%d %H:%M:%S', TRIM(data_hora_gmt))
    )) AS dia,
    COUNT(DISTINCT TRIM(id)) AS focos
  FROM `{{DATASET}}.bronze_focos_mensal`
  WHERE mes_referencia = @mes
  GROUP BY dia
),
streaming AS (
  SELECT data_deteccao AS dia, COUNT(DISTINCT id) AS focos
  FROM `{{DATASET}}.silver_focos_streaming`
  WHERE data_deteccao BETWEEN @mes AND LAST_DAY(@mes)
  GROUP BY dia
),
publicados AS (
  SELECT DISTINCT dia
  FROM `{{DATASET}}.ops_replays`
  WHERE dia BETWEEN @mes AND LAST_DAY(@mes)
),
por_dia AS (
  SELECT
    o.dia,
    o.focos AS oficial,
    IFNULL(s.focos, 0) AS streaming,
    SAFE_DIVIDE(IFNULL(s.focos, 0), o.focos) AS cobertura
  FROM oficial AS o
  JOIN publicados AS p USING (dia)
  LEFT JOIN streaming AS s USING (dia)
)
SELECT
  'conciliacao_streaming' AS verificacao,
  CASE
    WHEN COUNT(*) = 0 THEN 'ok'                          -- Nenhum dia do mês publicado: nada a conciliar
    WHEN MIN(cobertura) >= COBERTURA_OK THEN 'ok'
    WHEN MIN(cobertura) >= COBERTURA_ALERTA THEN 'alerta'
    ELSE 'falha'
  END AS status,
  ROUND(AVG(cobertura), 4) AS valor,
  TO_JSON_STRING(STRUCT(
    @mes AS mes,
    COUNT(*) AS dias_publicados,
    ARRAY_AGG(STRUCT(dia, oficial, streaming, ROUND(cobertura, 4) AS cobertura) ORDER BY dia) AS dias
  )) AS detalhe,
  @dag_run_id AS dag_run_id,
  CURRENT_TIMESTAMP() AS verificado_em
FROM por_dia;
