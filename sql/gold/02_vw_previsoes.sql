-- =============================================================================
-- Previsões da API sobre os focos de streaming: cada foco que chega depois da
-- data de corte, com a probabilidade de ser intenso e a classe prevista que o
-- Dataflow gravou ao chamar POST /predict/lote, e, quando o satélite mediu o
-- FRP, o rótulo real.
--
--   uso = 'avaliacao'   foco com FRP: a previsão é comparada com o real
--                       (é o que a vw_monitoramento mede)
--   uso = 'estimativa'  foco sem FRP (METOP-B, METOP-C, MSG-03): a previsão é a
--                       única informação de intensidade, e real_intenso é nulo
--
-- A coluna uso mantém a estimativa sempre separada do que foi medido: nenhuma
-- consulta deve somar as duas.
--
-- De onde vem a previsão (fonte_previsao):
--   'dataflow'      gravada na Silver pelo passo Inferir, com status_inferencia = 'ok'
--   'reinferencia'  o Dataflow não conseguiu (status_inferencia nulo, de antes
--                   do Trabalho Final, ou 'falha_api') e a DAG focos_reinferencia
--                   recuperou depois, em inferencias_reprocessadas
-- A da Silver tem prioridade (COALESCE). Foco ainda sem previsão fica fora,
-- assim como satelite_desconhecido e entrada_invalida, que a API recusa.
--
-- Lê a Silver de streaming direto, e não a vw_focos_unificada, porque a
-- unificada mantém o esquema do Trabalho 2, sem as colunas da inferência. A
-- deduplicação segue a da unificada, com uma diferença: se o Pub/Sub repetiu o
-- foco e só uma das gravações tem previsão, vale ela (a mesma preferência da
-- DAG focos_reinferencia); entre iguais, vale o primeiro gravado. data_deteccao
-- fica no PARTITION BY para que um filtro de data feito sobre esta view chegue
-- às partições da Silver.
--
-- O rótulo real usa o mesmo limiar do treino (frp > limiar da órbita), e as
-- colunas do Trabalho 2 continuam com os mesmos nomes e na mesma ordem: quem
-- lia a versão com ML.PREDICT continua funcionando.
--
-- Rodar depois de sql/streaming/04_silver_colunas_inferencia.sql (as colunas
-- da inferência na Silver) e de sql/ops/03_inferencias_reprocessadas.sql.
-- Rodar de novo só substitui a definição.
--
-- Executar: bash sql/run_sql.sh sql/gold/02_vw_previsoes.sql
-- =============================================================================

CREATE OR REPLACE VIEW `{{DATASET}}.vw_previsoes`
OPTIONS (description = 'Focos de streaming com a previsão da API (Dataflow ou reinferência); uso separa avaliação (com FRP) de estimativa (sem FRP)')
AS
WITH
silver AS (
  SELECT *
  FROM `{{DATASET}}.silver_focos_streaming`
  WHERE data_deteccao >= DATE '{{DATA_CORTE}}'
  QUALIFY ROW_NUMBER() OVER (
    PARTITION BY data_deteccao, id
    ORDER BY probabilidade_intenso IS NULL, ingerido_em
  ) = 1
),
-- A reinferência grava com MERGE por id, mas a última gravação vale se houver mais de uma
reprocessadas AS (
  SELECT *
  FROM `{{DATASET}}.inferencias_reprocessadas`
  WHERE data_deteccao >= DATE '{{DATA_CORTE}}'
  QUALIFY ROW_NUMBER() OVER (PARTITION BY data_deteccao, id ORDER BY reprocessado_em DESC) = 1
),
previsoes AS (
  SELECT
    f.*,
    s.tipo_orbita,
    l.limiar,
    f.probabilidade_intenso IS NOT NULL AS do_dataflow,
    r.probabilidade_intenso AS prob_reinferencia,
    r.previsto_intenso AS previsto_reinferencia,
    r.versao_modelo AS versao_reinferencia,
    r.reprocessado_em
  FROM silver AS f
  LEFT JOIN reprocessadas AS r
    ON r.id = f.id AND r.data_deteccao = f.data_deteccao
  LEFT JOIN `{{DATASET}}.satelites` AS s USING (satelite)
  LEFT JOIN `{{DATASET}}.limiar_frp` AS l ON l.tipo_orbita = s.tipo_orbita
)
SELECT
  id, estado, municipio, satelite, tipo_orbita, bioma,
  lat, lon, data_hora_gmt, data_deteccao, publicado_em, ingerido_em,
  frp,
  IF(do_dataflow, probabilidade_intenso, prob_reinferencia) AS probabilidade_intenso,
  IF(do_dataflow, previsto_intenso, previsto_reinferencia) AS previsto_intenso,
  IF(frp IS NULL, NULL, frp > limiar) AS real_intenso,   -- Nulo: não há o que comparar
  IF(frp IS NULL, 'estimativa', 'avaliacao') AS uso,
  -- Colunas do Trabalho Final: de onde e quando veio a previsão
  IF(do_dataflow, 'dataflow', 'reinferencia') AS fonte_previsao,
  IF(do_dataflow, versao_modelo, versao_reinferencia) AS versao_modelo,
  status_inferencia,
  inferido_em,
  latencia_inferencia_ms,
  reprocessado_em
FROM previsoes
WHERE do_dataflow
   OR (prob_reinferencia IS NOT NULL
       AND (status_inferencia IS NULL OR status_inferencia = 'falha_api'));
