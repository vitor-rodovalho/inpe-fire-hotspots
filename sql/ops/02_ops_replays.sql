-- =============================================================================
-- Operação: dias já publicados no tópico de produção (focos-replay).
--
-- A deduplicação do Dataflow lembra os ids por só 10 minutos, então publicar
-- de novo um dia duplica os focos na Silver e nos agregados. A DAG
-- focos_ingestao_diaria consulta esta tabela antes de publicar e recusa um dia
-- que já esteja aqui. Dentro do Cloud Run Job o estado do replay some a cada
-- execução, então esta tabela é a única trava.
--
-- resultado: 'sucesso' ou 'falha'. Um replay que caiu no meio também é
-- registrado (como 'falha'): repetir duplicaria a parte já publicada, e a
-- decisão de republicar fica com uma pessoa.
--
-- Carga inicial: os dias que os replays do Trabalho 2 já publicaram estão na
-- Silver de streaming, mas não nesta tabela. O MERGE abaixo registra cada dia
-- presente na Silver e ausente aqui, com dag_run_id = 'carga_inicial'; sem ele,
-- a DAG publicaria esses dias de novo. Rodar de novo não duplica nada.
--
-- Executar (depois de sql/streaming/01): bash sql/run_sql.sh sql/ops/02_ops_replays.sql
-- =============================================================================

CREATE TABLE IF NOT EXISTS `{{DATASET}}.ops_replays` (
  dia DATE NOT NULL OPTIONS (description = 'Dia de detecção publicado (arquivo diário do INPE)'),
  mensagens INT64 OPTIONS (description = 'Linhas do arquivo no manifesto (DAG) ou focos na Silver (carga inicial)'),
  publicado_em TIMESTAMP OPTIONS (description = 'Quando a publicação terminou'),
  dag_run_id STRING OPTIONS (description = 'Execução do Airflow que publicou, ou carga_inicial'),
  resultado STRING OPTIONS (description = 'sucesso ou falha (replay que caiu no meio)')
)
CLUSTER BY dia
OPTIONS (description = 'Dias publicados no tópico de produção; a DAG de ingestão recusa repetir um dia daqui');

-- resultado é acréscimo ao manifesto: entra também numa tabela criada antes
-- com o esquema do manifesto (como a do sql/teste/02_dados_final.sql)
ALTER TABLE `{{DATASET}}.ops_replays`
  ADD COLUMN IF NOT EXISTS resultado STRING
    OPTIONS (description = 'sucesso ou falha (replay que caiu no meio)');

MERGE `{{DATASET}}.ops_replays` AS r
USING (
  SELECT data_deteccao AS dia, COUNT(DISTINCT id) AS mensagens, MAX(publicado_em) AS publicado_em
  FROM `{{DATASET}}.silver_focos_streaming`
  WHERE data_deteccao >= DATE '{{DATA_CORTE}}'
  GROUP BY dia
) AS s
ON r.dia = s.dia
WHEN NOT MATCHED THEN
  INSERT (dia, mensagens, publicado_em, dag_run_id, resultado)
  VALUES (s.dia, s.mensagens, s.publicado_em, 'carga_inicial', 'sucesso');

-- Conferência: dias registrados
SELECT dia, mensagens, publicado_em, dag_run_id, resultado
FROM `{{DATASET}}.ops_replays`
ORDER BY dia;
