-- Paridade em produção: a probabilidade que a API devolveu ao Dataflow (gravada
-- na Silver) contra o ML.PREDICT do modelo no BigQuery, nos mesmos focos.
--
-- No Trabalho 2 a paridade foi conferida em 50 focos fixos (model/paridade.jsonl).
-- Aqui ela é medida nos focos que passaram de verdade pelo streaming: uma
-- amostra de 1 em cada UM_EM_CADA focos com status 'ok' do dia DIA (padrão: o
-- último dia publicado com sucesso, segundo ops_replays). A API arredonda na 4ª casa, então
-- a diferença máxima esperada é de 0,00005, e nenhuma classe deve discordar.
--
-- As variáveis do ML.PREDICT são as da Gold de treino (sql/gold/01): hora e mês
-- de data_hora_gmt em GMT e tipo_orbita de satelites. O modelo é lido de
-- {{DATASET_ORIGEM}}, para a consulta rodar também no modo teste.
--
-- Custo: ML.PREDICT de um dia da Silver (alguns MB; rodar antes com DRY_RUN=1).
-- Executar: bash sql/run_sql.sh sql/demo/09_paridade_producao.sql

DECLARE DIA DATE DEFAULT (
  SELECT MAX(dia) FROM `{{DATASET}}.ops_replays` WHERE IFNULL(resultado, 'sucesso') = 'sucesso'
);
DECLARE UM_EM_CADA INT64 DEFAULT 10;
DECLARE LIMIAR_DIFERENCA FLOAT64 DEFAULT 0.0001;   -- Acima disto, o foco conta como divergente

WITH
amostra AS (
  SELECT
    f.id, f.probabilidade_intenso AS prob_api, f.previsto_intenso AS intenso_api,
    f.lat, f.lon,
    EXTRACT(HOUR FROM f.data_hora_gmt) AS hora,
    EXTRACT(MONTH FROM f.data_hora_gmt) AS mes,
    s.tipo_orbita,
    f.bioma, f.numero_dias_sem_chuva, f.precipitacao, f.risco_fogo
  FROM `{{DATASET}}.silver_focos_streaming` AS f
  JOIN `{{DATASET}}.satelites` AS s USING (satelite)
  WHERE f.data_deteccao = DIA
    AND f.status_inferencia = 'ok'
    AND MOD(ABS(FARM_FINGERPRINT(f.id)), UM_EM_CADA) = 0
),
comparacao AS (
  SELECT
    id, prob_api, intenso_api,
    (SELECT x.prob FROM UNNEST(predicted_foco_intenso_probs) AS x WHERE x.label) AS prob_bigquery,
    predicted_foco_intenso AS intenso_bigquery
  FROM ML.PREDICT(MODEL `{{DATASET_ORIGEM}}.modelo_foco_intenso`, (SELECT * FROM amostra))
)
SELECT
  DIA AS dia,
  COUNT(*) AS focos_comparados,
  MAX(ABS(prob_api - prob_bigquery)) AS diferenca_maxima,
  AVG(ABS(prob_api - prob_bigquery)) AS diferenca_media,
  COUNTIF(ABS(prob_api - prob_bigquery) > LIMIAR_DIFERENCA) AS focos_divergentes,
  COUNTIF(intenso_api != intenso_bigquery) AS classes_diferentes
FROM comparacao;
