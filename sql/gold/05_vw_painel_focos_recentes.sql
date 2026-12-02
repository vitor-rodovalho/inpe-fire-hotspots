-- =============================================================================
-- Focos que chegaram nas últimas HORAS_JANELA horas, com a probabilidade da
-- API, para o mapa do painel (frontend/).
--
-- "Recente" é pela chegada na Silver (ingerido_em), e não pela detecção: no
-- replay, o dia publicado é antigo, mas os focos chegam agora. Entram todos os
-- focos, inclusive os sem previsão (status_inferencia diferente de 'ok' e sem
-- reinferência), para o mapa mostrar que nenhum foco é perdido quando a API
-- falha: o painel pinta esses de cinza.
--
-- A previsão segue a mesma regra da vw_previsoes (a do Dataflow e, na falta
-- dela, a da reinferência), repetida aqui porque a vw_previsoes deixa de fora
-- os focos sem previsão.
--
-- Custo: a Silver de streaming exige filtro de partição, e o dia da detecção
-- não diz quando o foco chegou. O filtro é a data de corte, então cada
-- consulta lê as colunas usadas de todos os dias de streaming (cerca de 150 MB
-- com o volume do Trabalho 2, uns US$ 0,001). O painel guarda o resultado em
-- cache por 30 s. Quem consulta pode filtrar data_deteccao para ler menos.
--
-- Executar: bash sql/run_sql.sh sql/gold/05_vw_painel_focos_recentes.sql
-- =============================================================================

CREATE OR REPLACE VIEW `{{DATASET}}.vw_painel_focos_recentes`
OPTIONS (description = 'Focos das últimas 24 h de chegada, com a probabilidade da API, para o mapa do painel')
AS
WITH
recentes AS (
  SELECT
    id, lat, lon, data_hora_gmt, data_deteccao, satelite, estado, municipio, bioma, frp,
    publicado_em, ingerido_em,
    probabilidade_intenso, previsto_intenso, status_inferencia, inferido_em
  FROM `{{DATASET}}.silver_focos_streaming`
  WHERE data_deteccao >= DATE '{{DATA_CORTE}}'
    AND ingerido_em >= TIMESTAMP_SUB(CURRENT_TIMESTAMP(), INTERVAL 24 HOUR)   -- HORAS_JANELA
  -- Como na vw_previsoes: entre gravações repetidas, a que tem previsão
  QUALIFY ROW_NUMBER() OVER (
    PARTITION BY data_deteccao, id
    ORDER BY probabilidade_intenso IS NULL, ingerido_em
  ) = 1
),
reprocessadas AS (
  SELECT id, data_deteccao, probabilidade_intenso, previsto_intenso
  FROM `{{DATASET}}.inferencias_reprocessadas`
  WHERE data_deteccao >= DATE '{{DATA_CORTE}}'
  QUALIFY ROW_NUMBER() OVER (PARTITION BY data_deteccao, id ORDER BY reprocessado_em DESC) = 1
)
SELECT
  f.id, f.lat, f.lon, f.data_hora_gmt, f.data_deteccao,
  f.satelite, f.estado, f.municipio, f.bioma, f.frp,
  f.publicado_em, f.ingerido_em, f.inferido_em,
  f.status_inferencia,
  COALESCE(f.probabilidade_intenso, r.probabilidade_intenso) AS probabilidade_intenso,
  COALESCE(f.previsto_intenso, r.previsto_intenso) AS previsto_intenso,
  CASE
    WHEN f.probabilidade_intenso IS NOT NULL THEN 'dataflow'
    WHEN r.probabilidade_intenso IS NOT NULL THEN 'reinferencia'
    ELSE 'sem_previsao'
  END AS fonte_previsao
FROM recentes AS f
LEFT JOIN reprocessadas AS r
  ON r.id = f.id AND r.data_deteccao = f.data_deteccao;
