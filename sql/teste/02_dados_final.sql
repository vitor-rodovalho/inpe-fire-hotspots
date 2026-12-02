-- =============================================================================
-- Dados de teste do Trabalho Final: monta no dataset de teste as tabelas que as
-- views do painel leem, antes de o Dataflow com inferência (Frente A) e as DAGs
-- (Frente C) existirem.
--
--   silver_focos_streaming     Focos reais de DIA_INICIO a DIA_FIM, copiados
--                              da Silver de streaming, com as 6 colunas novas
--                              da inferência (manifesto, seção 7.3)
--   inferencias_reprocessadas  Parte dos focos sem inferência ou com falha_api,
--                              como se a DAG focos_reinferencia tivesse rodado
--   ops_replays                Um registro por dia copiado
--   ops_saude                  As 7 verificações da focos_saude a cada 15 min
--                              nas últimas 24 h, com algumas falhas e alertas
--   satelites, limiar_frp      Cópias inteiras do dataset real
--
-- A probabilidade vem do ML.PREDICT do modelo real, arredondada na 4ª casa como
-- a API faz (api/app/main.py), então as métricas e a paridade saem com números
-- plausíveis. Os horários são deslocados para as últimas HORAS_RECENTES horas
-- antes da execução, para o mapa de focos recentes ter o que mostrar: rodar de
-- novo renova os dados. Os sorteios usam o id do foco (FARM_FINGERPRINT), então
-- os mesmos focos recebem o mesmo status a cada execução.
--
-- Os esquemas de inferencias_reprocessadas, ops_saude e ops_replays são os de
-- sql/ops/ (seção 7.4 do manifesto mais as colunas status_inferencia e
-- resultado). Se sql/ops/ mudar, atualizar aqui também.
--
-- Só roda no modo teste. Sem DATASET_TESTE, o ASSERT abaixo para o script, para
-- que as tabelas reais nunca sejam substituídas.
--
-- Executar:
--   DATASET_TESTE=focos_teste DRY_RUN=1 bash sql/run_sql.sh sql/teste/02_dados_final.sql
--   DATASET_TESTE=focos_teste bash sql/run_sql.sh sql/teste/02_dados_final.sql
-- =============================================================================

DECLARE DIA_INICIO DATE DEFAULT DATE '2026-10-07';
DECLARE DIA_FIM DATE DEFAULT DATE '2026-10-08';
DECLARE HORAS_RECENTES INT64 DEFAULT 6;       -- Janela em que os focos "chegam" no teste
DECLARE VERSAO_MODELO STRING DEFAULT 'foco_intenso_v1';
DECLARE CASAS_DECIMAIS INT64 DEFAULT 4;       -- Como a API arredonda a probabilidade

-- Frações sorteadas por foco (somam a partir de 0)
DECLARE FRACAO_SEM_INFERENCIA FLOAT64 DEFAULT 0.02;   -- Gravados antes do Final
DECLARE FRACAO_FALHA_API FLOAT64 DEFAULT 0.02;
DECLARE FRACAO_ENTRADA_INVALIDA FLOAT64 DEFAULT 0.005;
DECLARE FRACAO_FALHA_PICO FLOAT64 DEFAULT 0.30;       -- Falha da API durante o pico simulado
DECLARE FRACAO_REPROCESSADA FLOAT64 DEFAULT 0.60;     -- Dos sem inferência ou com falha

DECLARE AGORA TIMESTAMP DEFAULT CURRENT_TIMESTAMP();
DECLARE PRIMEIRA_DETECCAO TIMESTAMP;
DECLARE ULTIMA_DETECCAO TIMESTAMP;
DECLARE FATOR FLOAT64;   -- Quanto do intervalo real cabe em cada segundo do teste

ASSERT '{{DATASET}}' != '{{DATASET_ORIGEM}}'
AS 'Modo teste desligado: rode com DATASET_TESTE=focos_teste, senão as tabelas reais seriam substituídas';

-- Referências: cópias inteiras (são pequenas)
CREATE OR REPLACE TABLE `{{DATASET}}.satelites`
OPTIONS (description = 'Cópia de satelites para o teste do painel')
AS
SELECT * FROM `{{DATASET_ORIGEM}}.satelites`;

CREATE OR REPLACE TABLE `{{DATASET}}.limiar_frp`
OPTIONS (description = 'Cópia de limiar_frp para o teste do painel')
AS
SELECT * FROM `{{DATASET_ORIGEM}}.limiar_frp`;

SET (PRIMEIRA_DETECCAO, ULTIMA_DETECCAO) = (
  SELECT AS STRUCT MIN(data_hora_gmt), MAX(data_hora_gmt)
  FROM `{{DATASET_ORIGEM}}.silver_focos_streaming`
  WHERE data_deteccao BETWEEN DIA_INICIO AND DIA_FIM
);
SET FATOR = HORAS_RECENTES * 3600 / TIMESTAMP_DIFF(ULTIMA_DETECCAO, PRIMEIRA_DETECCAO, SECOND);

-- -----------------------------------------------------------------------------
-- Silver de streaming com as colunas da inferência
-- -----------------------------------------------------------------------------
CREATE TEMP TABLE focos AS
WITH base AS (
  SELECT
    -- A inferência é simulada abaixo: as colunas que o Dataflow grava na Silver real ficam de fora
    f.* EXCEPT (
      publicado_em, ingerido_em,
      probabilidade_intenso, previsto_intenso, versao_modelo,
      status_inferencia, inferido_em, latencia_inferencia_ms
    ),
    s.tipo_orbita,
    -- Sorteios estáveis por foco, entre 0 e 1
    MOD(ABS(FARM_FINGERPRINT(CONCAT(f.id, ':status'))), 100000) / 100000 AS u_status,
    MOD(ABS(FARM_FINGERPRINT(CONCAT(f.id, ':fila'))), 100000) / 100000 AS u_fila,
    MOD(ABS(FARM_FINGERPRINT(CONCAT(f.id, ':api'))), 100000) / 100000 AS u_api,
    -- A ordem de chegada segue a da detecção, comprimida nas últimas horas
    TIMESTAMP_SUB(
      AGORA,
      INTERVAL CAST(TIMESTAMP_DIFF(ULTIMA_DETECCAO, f.data_hora_gmt, SECOND) * FATOR * 1000 AS INT64) MILLISECOND
    ) AS chegada
  FROM `{{DATASET_ORIGEM}}.silver_focos_streaming` AS f
  LEFT JOIN `{{DATASET}}.satelites` AS s USING (satelite)
  WHERE f.data_deteccao BETWEEN DIA_INICIO AND DIA_FIM
  QUALIFY ROW_NUMBER() OVER (PARTITION BY f.data_deteccao, f.id ORDER BY f.ingerido_em) = 1
),
previstos AS (
  SELECT
    p.* EXCEPT (predicted_foco_intenso, predicted_foco_intenso_probs),
    ROUND((SELECT x.prob FROM UNNEST(p.predicted_foco_intenso_probs) AS x WHERE x.label), CASAS_DECIMAIS)
      AS prob_modelo,
    p.predicted_foco_intenso AS intenso_modelo
  FROM ML.PREDICT(MODEL `{{DATASET_ORIGEM}}.modelo_foco_intenso`, (
    SELECT
      *,
      EXTRACT(HOUR FROM data_hora_gmt) AS hora,
      EXTRACT(MONTH FROM data_hora_gmt) AS mes
    FROM base
  )) AS p
),
com_status AS (
  SELECT
    *,
    -- Pico de falha da API: 15 minutos, 2 horas antes da execução
    chegada BETWEEN TIMESTAMP_SUB(AGORA, INTERVAL 135 MINUTE) AND TIMESTAMP_SUB(AGORA, INTERVAL 120 MINUTE)
      AS no_pico,
    CASE
      WHEN tipo_orbita IS NULL THEN 'satelite_desconhecido'
      WHEN u_status < FRACAO_SEM_INFERENCIA THEN NULL
      WHEN chegada BETWEEN TIMESTAMP_SUB(AGORA, INTERVAL 135 MINUTE) AND TIMESTAMP_SUB(AGORA, INTERVAL 120 MINUTE)
        AND u_status < FRACAO_SEM_INFERENCIA + FRACAO_FALHA_PICO THEN 'falha_api'
      WHEN u_status < FRACAO_SEM_INFERENCIA + FRACAO_FALHA_API THEN 'falha_api'
      WHEN u_status < FRACAO_SEM_INFERENCIA + FRACAO_FALHA_API + FRACAO_ENTRADA_INVALIDA THEN 'entrada_invalida'
      ELSE 'ok'
    END AS status_inferencia,
    -- Publicação até a Silver: 2 a 20 s de fila; espera do lote até 2 s;
    -- chamada da API entre 80 e 400 ms (no pico, até 10 s, o timeout)
    2 + 18 * u_fila AS fila_s,
    2 * u_api AS espera_lote_s,
    IF(
      chegada BETWEEN TIMESTAMP_SUB(AGORA, INTERVAL 135 MINUTE) AND TIMESTAMP_SUB(AGORA, INTERVAL 120 MINUTE),
      1000 + 9000 * u_api,
      80 + 320 * u_api
    ) AS latencia_ms
  FROM previstos
)
SELECT
  * EXCEPT (chegada),
  chegada AS publicado_em,
  TIMESTAMP_ADD(chegada, INTERVAL CAST(fila_s * 1000 AS INT64) MILLISECOND) AS ingerido_em,
  TIMESTAMP_ADD(
    chegada,
    INTERVAL CAST((fila_s + espera_lote_s) * 1000 + latencia_ms AS INT64) MILLISECOND
  ) AS inferido_em
FROM com_status;

-- Colunas na ordem da Silver real, com as 6 novas no fim (ALTER TABLE ... ADD COLUMN)
CREATE OR REPLACE TABLE `{{DATASET}}.silver_focos_streaming`
PARTITION BY data_deteccao
CLUSTER BY estado, satelite
OPTIONS (
  require_partition_filter = TRUE,
  description = 'Teste do painel: focos reais com a inferência simulada (sql/teste/02_dados_final.sql)'
)
AS
SELECT
  id, lat, lon, data_hora_gmt, satelite, municipio, estado, pais,
  municipio_id, estado_id, pais_id,
  numero_dias_sem_chuva, precipitacao, risco_fogo, bioma, frp,
  data_deteccao, origem, publicado_em, ingerido_em,
  IF(status_inferencia = 'ok', prob_modelo, NULL) AS probabilidade_intenso,
  IF(status_inferencia = 'ok', intenso_modelo, NULL) AS previsto_intenso,
  IF(status_inferencia IN ('ok', 'satelite_desconhecido', 'entrada_invalida'), VERSAO_MODELO, NULL)
    AS versao_modelo,
  status_inferencia,
  IF(status_inferencia IS NULL, NULL, inferido_em) AS inferido_em,
  IF(status_inferencia IS NULL, NULL, latencia_ms) AS latencia_inferencia_ms
FROM focos;

-- -----------------------------------------------------------------------------
-- Reinferência: parte dos focos sem inferência ou com falha_api, recuperada
-- uma hora depois da chegada (nunca no futuro)
-- -----------------------------------------------------------------------------
-- DROP antes: CREATE OR REPLACE não aceita mudar o cluster de uma tabela que já existe
DROP TABLE IF EXISTS `{{DATASET}}.inferencias_reprocessadas`;
CREATE TABLE `{{DATASET}}.inferencias_reprocessadas` (
  id STRING,
  data_deteccao DATE,
  probabilidade_intenso FLOAT64,
  previsto_intenso BOOL,
  versao_modelo STRING,
  reprocessado_em TIMESTAMP,
  status_inferencia STRING
)
PARTITION BY data_deteccao
CLUSTER BY id
OPTIONS (description = 'Teste do painel: focos recuperados pela focos_reinferencia (simulado)');

INSERT INTO `{{DATASET}}.inferencias_reprocessadas`
SELECT
  id, data_deteccao, prob_modelo, intenso_modelo, VERSAO_MODELO,
  LEAST(TIMESTAMP_ADD(ingerido_em, INTERVAL 1 HOUR), AGORA),
  'ok'
FROM focos
WHERE (status_inferencia IS NULL OR status_inferencia = 'falha_api')
  AND MOD(ABS(FARM_FINGERPRINT(CONCAT(id, ':reproc'))), 100000) / 100000 < FRACAO_REPROCESSADA;

-- -----------------------------------------------------------------------------
-- Operação: replays registrados e verificações de saúde
-- -----------------------------------------------------------------------------
-- DROP antes: CREATE OR REPLACE não aceita mudar o cluster de uma tabela que já existe
DROP TABLE IF EXISTS `{{DATASET}}.ops_replays`;
CREATE TABLE `{{DATASET}}.ops_replays` (
  dia DATE,
  mensagens INT64,
  publicado_em TIMESTAMP,
  dag_run_id STRING,
  resultado STRING
)
CLUSTER BY dia
OPTIONS (description = 'Teste do painel: dias publicados no tópico (simulado)');

INSERT INTO `{{DATASET}}.ops_replays`
SELECT
  data_deteccao,
  COUNT(*),
  MIN(publicado_em),
  CONCAT('manual__teste_', FORMAT_DATE('%Y%m%d', data_deteccao)),
  'sucesso'
FROM focos
GROUP BY data_deteccao;

-- DROP antes: CREATE OR REPLACE não aceita mudar o cluster de uma tabela que já existe
DROP TABLE IF EXISTS `{{DATASET}}.ops_saude`;
CREATE TABLE `{{DATASET}}.ops_saude` (
  verificacao STRING,
  status STRING,
  valor FLOAT64,
  detalhe STRING,
  dag_run_id STRING,
  verificado_em TIMESTAMP
)
PARTITION BY DATE(verificado_em)
CLUSTER BY verificacao
OPTIONS (
  require_partition_filter = TRUE,
  description = 'Teste do painel: verificações da focos_saude (simulado)'
);

-- A cada 15 min, as 7 verificações. Fora do normal: a API fora do ar por 30 min
-- (6 h antes), a fila acumulando (4 h antes) e a taxa de falha no pico da API
-- (2 h antes, o mesmo dos focos com falha_api acima)
INSERT INTO `{{DATASET}}.ops_saude`
WITH
horarios AS (
  SELECT
    t AS verificado_em,
    TIMESTAMP_DIFF(AGORA, t, MINUTE) AS minutos_atras,
    CONCAT('scheduled__', FORMAT_TIMESTAMP('%Y-%m-%dT%H:%M:00+00:00', t)) AS dag_run_id
  FROM UNNEST(GENERATE_TIMESTAMP_ARRAY(
    TIMESTAMP_SUB(TIMESTAMP_TRUNC(AGORA, MINUTE), INTERVAL 24 HOUR),
    TIMESTAMP_TRUNC(AGORA, MINUTE),
    INTERVAL 15 MINUTE)) AS t
),
verificacoes AS (
  SELECT v FROM UNNEST([
    'api_health', 'dataflow_estado', 'pubsub_fila', 'silver_frescor',
    'taxa_falha_api', 'job_download', 'job_replay']) AS v
)
SELECT
  v AS verificacao,
  CASE
    WHEN v = 'api_health' AND minutos_atras BETWEEN 345 AND 375 THEN 'falha'
    WHEN v = 'pubsub_fila' AND minutos_atras BETWEEN 225 AND 255 THEN 'alerta'
    WHEN v = 'taxa_falha_api' AND minutos_atras BETWEEN 120 AND 135 THEN 'falha'
    ELSE 'ok'
  END AS status,
  CASE v
    WHEN 'api_health' THEN IF(minutos_atras BETWEEN 345 AND 375, 30000, 140 + MOD(minutos_atras, 7) * 10)
    WHEN 'dataflow_estado' THEN 1   -- 1 = job ativo (sql/ops, docs/contracts.md)
    WHEN 'pubsub_fila' THEN IF(minutos_atras BETWEEN 225 AND 255, 25000, MOD(minutos_atras, 11) * 40)
    WHEN 'silver_frescor' THEN 30 + MOD(minutos_atras, 5) * 20
    WHEN 'taxa_falha_api' THEN IF(minutos_atras BETWEEN 120 AND 135, 0.30, 0.02)
    ELSE NULL
  END AS valor,
  CASE v
    WHEN 'api_health' THEN IF(minutos_atras BETWEEN 345 AND 375, 'Timeout de 30 s no /health', 'Tempo de resposta do /health em ms')
    WHEN 'dataflow_estado' THEN 'Job focos-streaming ativo'
    WHEN 'pubsub_fila' THEN 'Mensagens não confirmadas na assinatura'
    WHEN 'silver_frescor' THEN 'Segundos desde o último foco na Silver'
    WHEN 'taxa_falha_api' THEN 'Fração de focos com falha_api na última hora'
    WHEN 'job_download' THEN 'Última execução: SUCCEEDED'
    WHEN 'job_replay' THEN 'Última execução: SUCCEEDED'
  END AS detalhe,
  dag_run_id,
  verificado_em
FROM horarios
CROSS JOIN verificacoes;

-- Resultado, para conferir
SELECT
  IFNULL(status_inferencia, '(sem inferência)') AS status_inferencia,
  COUNT(*) AS focos,
  COUNTIF(frp IS NULL) AS sem_frp,
  ROUND(AVG(probabilidade_intenso), 4) AS prob_media,
  ROUND(AVG(latencia_inferencia_ms), 1) AS latencia_media_ms
FROM `{{DATASET}}.silver_focos_streaming`
WHERE data_deteccao BETWEEN DIA_INICIO AND DIA_FIM
GROUP BY status_inferencia
ORDER BY focos DESC;
