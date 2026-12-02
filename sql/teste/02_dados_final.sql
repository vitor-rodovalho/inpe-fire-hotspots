-- =============================================================================
-- Dados de teste do Trabalho Final: preenche no dataset de teste as tabelas que
-- as views do painel leem, com focos reais e a inferência e a operação
-- simuladas.
--
--   silver_focos_streaming     Focos reais de DIA_INICIO a DIA_FIM, copiados
--                              da Silver de streaming, com as 6 colunas da
--                              inferência (manifesto, seção 7.3)
--   inferencias_reprocessadas  Parte dos focos sem inferência ou com falha_api,
--                              como se a DAG focos_reinferencia tivesse rodado
--   ops_replays                Um registro por dia copiado
--   ops_saude                  As 7 verificações da focos_saude a cada 15 min
--                              nas últimas 24 h, com falhas e um alerta, e uma
--                              conciliacao_streaming
--   satelites, limiar_frp      Cópias inteiras do dataset real
--
-- O script não cria as tabelas do streaming nem as de operação: elas saem dos
-- SQL das Frentes A e C (comando abaixo), com os mesmos esquemas da produção.
-- Ele só troca as próprias linhas, e o resto do dataset de teste fica como
-- está (os focos do job de teste da Frente A, o que as DAGs da Frente C gravam
-- com teste = true):
--   - Silver e inferencias_reprocessadas: os dias DIA_INICIO a DIA_FIM;
--   - ops_replays: os mesmos dias;
--   - ops_saude: as linhas com dag_run_id começando por PREFIXO_SIMULADO.
--
-- A probabilidade vem do ML.PREDICT do modelo real, arredondada na 4ª casa como
-- a API faz (api/app/main.py), então as métricas e a paridade saem com números
-- plausíveis. Os horários são deslocados para as últimas HORAS_RECENTES horas
-- antes da execução, para o mapa de focos recentes ter o que mostrar: rodar de
-- novo renova os dados. Os sorteios usam o id do foco (FARM_FINGERPRINT), então
-- os mesmos focos recebem o mesmo status a cada execução.
--
-- As verificações seguem as regras e unidades da focos_saude
-- (orchestration/dags/comum/regras_saude.py e docs/contracts.md): api_health
-- em ms, silver_frescor em minutos, taxa_falha_api em fração, job_* em horas.
-- O frescor e a taxa de falha são calculados dos próprios focos simulados,
-- como as consultas sql/ops/consultas/06 e 07 fazem na Silver.
--
-- Só roda no modo teste. Sem DATASET_TESTE, o ASSERT abaixo para o script, para
-- que as tabelas reais nunca sejam alteradas.
--
-- Executar (as tabelas antes, com CREATE TABLE IF NOT EXISTS; rodar de novo
-- não apaga nada):
--   DATASET_TESTE=focos_teste bash sql/run_sql.sh \
--     sql/streaming/01_silver_focos_streaming.sql sql/streaming/04_silver_colunas_inferencia.sql \
--     sql/ops/*.sql sql/teste/02_dados_final.sql
-- Com as tabelas já criadas, basta o último arquivo. Para ver o custo antes,
-- DRY_RUN=1 na frente.
-- =============================================================================

DECLARE DIA_INICIO DATE DEFAULT DATE '2026-10-07';
DECLARE DIA_FIM DATE DEFAULT DATE '2026-10-08';
DECLARE HORAS_RECENTES INT64 DEFAULT 6;       -- Janela em que os focos "chegam" no teste
DECLARE VERSAO_MODELO STRING DEFAULT 'foco_intenso_v1';
DECLARE CASAS_DECIMAIS INT64 DEFAULT 4;       -- Como a API arredonda a probabilidade
DECLARE PREFIXO_SIMULADO STRING DEFAULT 'simulado__';   -- dag_run_id das linhas de operação deste script

-- Frações sorteadas por foco (somam a partir de 0)
DECLARE FRACAO_SEM_INFERENCIA FLOAT64 DEFAULT 0.02;   -- Gravados antes do Final
DECLARE FRACAO_FALHA_API FLOAT64 DEFAULT 0.02;
DECLARE FRACAO_ENTRADA_INVALIDA FLOAT64 DEFAULT 0.005;
DECLARE FRACAO_FALHA_PICO FLOAT64 DEFAULT 0.30;       -- Falha da API durante o pico simulado
DECLARE FRACAO_REPROCESSADA FLOAT64 DEFAULT 0.60;     -- Dos sem inferência ou com falha

-- Pico de falha da API, em minutos antes da execução: os focos que chegam nele
-- têm mais falha_api, e o api_health falha
DECLARE PICO_INICIO_MIN INT64 DEFAULT 135;
DECLARE PICO_FIM_MIN INT64 DEFAULT 120;

-- Limiares da focos_saude (config.env)
DECLARE SAUDE_TAXA_FALHA_MAX FLOAT64 DEFAULT 0.05;
DECLARE SAUDE_FRESCOR_MAX_MIN FLOAT64 DEFAULT 20;

DECLARE AGORA TIMESTAMP DEFAULT CURRENT_TIMESTAMP();
DECLARE PRIMEIRA_DETECCAO TIMESTAMP;
DECLARE ULTIMA_DETECCAO TIMESTAMP;
DECLARE FATOR FLOAT64;   -- Quanto do intervalo real cabe em cada segundo do teste
DECLARE INICIO_REPLAY TIMESTAMP;

ASSERT '{{DATASET}}' != '{{DATASET_ORIGEM}}'
AS 'Modo teste desligado: rode com DATASET_TESTE=focos_teste, senão as tabelas reais seriam alteradas';

ASSERT (
  SELECT COUNT(*)
  FROM `{{DATASET}}.INFORMATION_SCHEMA.COLUMNS`
  WHERE (table_name = 'silver_focos_streaming' AND column_name = 'latencia_inferencia_ms')
     OR (table_name = 'inferencias_reprocessadas' AND column_name = 'status_inferencia')
     OR (table_name = 'ops_replays' AND column_name = 'resultado')
     OR (table_name = 'ops_saude' AND column_name = 'verificado_em')
) = 4
AS 'Faltam tabelas no dataset de teste: rode antes sql/streaming/01 e 04 e sql/ops/*.sql (comando no cabeçalho)';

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
-- Focos com a inferência simulada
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
com_pico AS (
  SELECT
    *,
    chegada BETWEEN TIMESTAMP_SUB(AGORA, INTERVAL PICO_INICIO_MIN MINUTE)
      AND TIMESTAMP_SUB(AGORA, INTERVAL PICO_FIM_MIN MINUTE) AS no_pico
  FROM previstos
),
com_status AS (
  SELECT
    *,
    CASE
      WHEN tipo_orbita IS NULL THEN 'satelite_desconhecido'
      WHEN u_status < FRACAO_SEM_INFERENCIA THEN NULL
      WHEN no_pico AND u_status < FRACAO_SEM_INFERENCIA + FRACAO_FALHA_PICO THEN 'falha_api'
      WHEN u_status < FRACAO_SEM_INFERENCIA + FRACAO_FALHA_API THEN 'falha_api'
      WHEN u_status < FRACAO_SEM_INFERENCIA + FRACAO_FALHA_API + FRACAO_ENTRADA_INVALIDA THEN 'entrada_invalida'
      ELSE 'ok'
    END AS status_inferencia,
    -- Publicação até a Silver: 2 a 20 s de fila; espera do lote até 2 s;
    -- chamada da API entre 80 e 400 ms (no pico, até 10 s, o timeout)
    2 + 18 * u_fila AS fila_s,
    2 * u_api AS espera_lote_s,
    IF(no_pico, 1000 + 9000 * u_api, 80 + 320 * u_api) AS latencia_ms
  FROM com_pico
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

SET INICIO_REPLAY = (SELECT MIN(publicado_em) FROM focos);

-- -----------------------------------------------------------------------------
-- Silver de streaming: troca só os dias do teste
-- -----------------------------------------------------------------------------
DELETE FROM `{{DATASET}}.silver_focos_streaming`
WHERE data_deteccao BETWEEN DIA_INICIO AND DIA_FIM;

INSERT INTO `{{DATASET}}.silver_focos_streaming` (
  id, lat, lon, data_hora_gmt, satelite, municipio, estado, pais,
  municipio_id, estado_id, pais_id,
  numero_dias_sem_chuva, precipitacao, risco_fogo, bioma, frp,
  data_deteccao, origem, publicado_em, ingerido_em,
  probabilidade_intenso, previsto_intenso, versao_modelo,
  status_inferencia, inferido_em, latencia_inferencia_ms
)
SELECT
  id, lat, lon, data_hora_gmt, satelite, municipio, estado, pais,
  municipio_id, estado_id, pais_id,
  numero_dias_sem_chuva, precipitacao, risco_fogo, bioma, frp,
  data_deteccao, origem, publicado_em, ingerido_em,
  IF(status_inferencia = 'ok', prob_modelo, NULL),
  IF(status_inferencia = 'ok', intenso_modelo, NULL),
  IF(status_inferencia IN ('ok', 'satelite_desconhecido', 'entrada_invalida'), VERSAO_MODELO, NULL),
  status_inferencia,
  IF(status_inferencia IS NULL, NULL, inferido_em),
  IF(status_inferencia IS NULL, NULL, latencia_ms)
FROM focos;

-- -----------------------------------------------------------------------------
-- Reinferência: parte dos focos sem inferência ou com falha_api, recuperada
-- uma hora depois da chegada (nunca no futuro)
-- -----------------------------------------------------------------------------
DELETE FROM `{{DATASET}}.inferencias_reprocessadas`
WHERE data_deteccao BETWEEN DIA_INICIO AND DIA_FIM;

INSERT INTO `{{DATASET}}.inferencias_reprocessadas` (
  id, data_deteccao, probabilidade_intenso, previsto_intenso, versao_modelo,
  reprocessado_em, status_inferencia
)
SELECT
  id, data_deteccao, prob_modelo, intenso_modelo, VERSAO_MODELO,
  LEAST(TIMESTAMP_ADD(ingerido_em, INTERVAL 1 HOUR), AGORA),
  'ok'
FROM focos
WHERE (status_inferencia IS NULL OR status_inferencia = 'falha_api')
  AND MOD(ABS(FARM_FINGERPRINT(CONCAT(id, ':reproc'))), 100000) / 100000 < FRACAO_REPROCESSADA;

-- -----------------------------------------------------------------------------
-- Operação: dias publicados
-- -----------------------------------------------------------------------------
DELETE FROM `{{DATASET}}.ops_replays`
WHERE dia BETWEEN DIA_INICIO AND DIA_FIM;

INSERT INTO `{{DATASET}}.ops_replays` (dia, mensagens, publicado_em, dag_run_id, resultado)
SELECT
  data_deteccao,
  COUNT(*),
  MAX(publicado_em),   -- Quando a publicação terminou
  CONCAT(PREFIXO_SIMULADO, FORMAT_DATE('%Y%m%d', data_deteccao)),
  'sucesso'
FROM focos
GROUP BY data_deteccao;

-- -----------------------------------------------------------------------------
-- Operação: verificações de saúde
-- -----------------------------------------------------------------------------
DELETE FROM `{{DATASET}}.ops_saude`
WHERE DATE(verificado_em) >= DATE '{{DATA_CORTE}}'
  AND STARTS_WITH(dag_run_id, PREFIXO_SIMULADO);

-- A cada 15 min, as 7 verificações da focos_saude. O job do Dataflow fica
-- ligado o dia todo, o download roda 10 min antes do replay, e o replay
-- começa HORAS_RECENTES horas antes da execução e ainda está rodando. Fora do
-- normal: a fila acumulando (4 h antes, alerta) e a API fora do ar no pico
-- (api_health em falha, e a taxa_falha_api em falha enquanto o pico pesa na
-- última hora)
INSERT INTO `{{DATASET}}.ops_saude` (verificacao, status, valor, detalhe, dag_run_id, verificado_em)
WITH
horarios AS (
  SELECT
    t AS verificado_em,
    TIMESTAMP_DIFF(AGORA, t, MINUTE) AS minutos_atras,
    CONCAT(PREFIXO_SIMULADO, FORMAT_TIMESTAMP('%Y-%m-%dT%H:%M:00+00:00', t)) AS dag_run_id
  FROM UNNEST(GENERATE_TIMESTAMP_ARRAY(
    TIMESTAMP_SUB(TIMESTAMP_TRUNC(AGORA, MINUTE), INTERVAL 24 HOUR),
    TIMESTAMP_TRUNC(AGORA, MINUTE),
    INTERVAL 15 MINUTE)) AS t
),
-- O que sql/ops/consultas/06 e 07 leriam da Silver em cada verificação
silver AS (
  SELECT
    h.verificado_em,
    MAX(IF(f.ingerido_em <= h.verificado_em, f.ingerido_em, NULL)) AS ultimo_ingerido_em,
    COUNTIF(f.ingerido_em BETWEEN TIMESTAMP_SUB(h.verificado_em, INTERVAL 1 HOUR) AND h.verificado_em)
      AS focos_hora,
    COUNTIF(f.ingerido_em BETWEEN TIMESTAMP_SUB(h.verificado_em, INTERVAL 1 HOUR) AND h.verificado_em
      AND f.status_inferencia = 'falha_api') AS falhas_hora
  FROM horarios AS h
  CROSS JOIN focos AS f
  GROUP BY h.verificado_em
),
momento AS (
  SELECT
    h.*,
    s.focos_hora,
    s.falhas_hora,
    s.ultimo_ingerido_em IS NOT NULL AS replay_rodando,   -- Já há foco do replay na Silver
    h.minutos_atras BETWEEN PICO_FIM_MIN AND PICO_INICIO_MIN AS api_fora,
    h.minutos_atras BETWEEN 225 AND 255 AS fila_atrasada,
    ROUND(TIMESTAMP_DIFF(h.verificado_em, s.ultimo_ingerido_em, SECOND) / 60, 1) AS minutos_frescor,
    ROUND(SAFE_DIVIDE(s.falhas_hora, s.focos_hora), 4) AS taxa,
    -- Mensagens na fila e idade da mais antiga, sorteadas pelo horário
    MOD(h.minutos_atras, 11) * 40 AS fila,
    2 + MOD(h.minutos_atras, 19) AS idade_fila_s,
    -- Último sucesso de cada job: o download de hoje ou o de ontem; o replay de ontem
    IF(
      h.verificado_em >= TIMESTAMP_SUB(INICIO_REPLAY, INTERVAL 10 MINUTE),
      TIMESTAMP_SUB(INICIO_REPLAY, INTERVAL 10 MINUTE),
      TIMESTAMP_SUB(INICIO_REPLAY, INTERVAL 24 * 60 + 10 MINUTE)
    ) AS sucesso_download,
    TIMESTAMP_SUB(INICIO_REPLAY, INTERVAL 24 HOUR) AS sucesso_replay
  FROM horarios AS h
  JOIN silver AS s USING (verificado_em)
),
linhas AS (
  SELECT
    'api_health' AS verificacao,
    IF(api_fora, 'falha', 'ok') AS status,
    IF(api_fora, 30000 + MOD(minutos_atras, 7) * 3, 140 + MOD(minutos_atras, 7) * 10) AS valor,
    IF(api_fora, 'sem resposta', CONCAT('HTTP 200 {"status":"ok","versao_modelo":"', VERSAO_MODELO, '"}'))
      AS detalhe,
    dag_run_id, verificado_em
  FROM momento
  UNION ALL
  SELECT 'dataflow_estado', 'ok', 1, 'job ativo: JOB_STATE_RUNNING', dag_run_id, verificado_em
  FROM momento
  UNION ALL
  SELECT
    'pubsub_fila',
    IF(replay_rodando AND fila_atrasada, 'alerta', 'ok'),
    CASE WHEN NOT replay_rodando THEN 0 WHEN fila_atrasada THEN 25000 ELSE fila END,
    CASE
      WHEN NOT replay_rodando THEN 'fila vazia'
      WHEN fila_atrasada THEN '25000 mensagens; a mais antiga espera há 1260 s'
      WHEN fila = 0 THEN 'fila vazia'
      ELSE FORMAT('%d mensagens em processamento (%d s)', fila, idade_fila_s)
    END,
    dag_run_id, verificado_em
  FROM momento
  UNION ALL
  SELECT
    'silver_frescor',
    IF(replay_rodando AND minutos_frescor > SAUDE_FRESCOR_MAX_MIN, 'falha', 'ok'),
    minutos_frescor,
    IF(
      replay_rodando,
      FORMAT('último foco gravado há %d min', CAST(ROUND(minutos_frescor) AS INT64)),
      'nenhum dia publicado nas últimas 24 h'
    ),
    dag_run_id, verificado_em
  FROM momento
  UNION ALL
  SELECT
    'taxa_falha_api',
    IF(taxa > SAUDE_TAXA_FALHA_MAX, 'falha', 'ok'),
    IFNULL(taxa, 0),
    IF(
      focos_hora = 0,
      'nenhum foco gravado na última hora',
      FORMAT('%d de %d focos com falha_api na última hora (%.1f%%)', falhas_hora, focos_hora, 100 * taxa)
    ),
    dag_run_id, verificado_em
  FROM momento
  UNION ALL
  SELECT
    'job_download', 'ok',
    ROUND(TIMESTAMP_DIFF(verificado_em, sucesso_download, MINUTE) / 60, 1),
    'a última execução terminou com sucesso',
    dag_run_id, verificado_em
  FROM momento
  UNION ALL
  SELECT
    'job_replay', 'ok',
    ROUND(TIMESTAMP_DIFF(verificado_em, sucesso_replay, MINUTE) / 60, 1),
    IF(replay_rodando, 'executando agora', 'a última execução terminou com sucesso'),
    dag_run_id, verificado_em
  FROM momento
)
SELECT * FROM linhas;

-- Conciliação com o arquivo mensal (focos_reprocessamento_batch), no formato de
-- sql/ops/consultas/01. O "oficial" é inventado: 1% a mais de focos que o
-- streaming gravou, para a cobertura ficar perto de 99%
INSERT INTO `{{DATASET}}.ops_saude` (verificacao, status, valor, detalhe, dag_run_id, verificado_em)
WITH por_dia AS (
  SELECT
    data_deteccao AS dia,
    COUNT(*) + DIV(COUNT(*), 100) AS oficial,
    COUNT(*) AS streaming
  FROM focos
  GROUP BY dia
)
SELECT
  'conciliacao_streaming',
  CASE
    WHEN MIN(streaming / oficial) >= 0.95 THEN 'ok'
    WHEN MIN(streaming / oficial) >= 0.80 THEN 'alerta'
    ELSE 'falha'
  END,
  ROUND(AVG(streaming / oficial), 4),
  TO_JSON_STRING(STRUCT(
    DATE_TRUNC(DIA_INICIO, MONTH) AS mes,
    COUNT(*) AS dias_publicados,
    ARRAY_AGG(STRUCT(dia, oficial, streaming, ROUND(streaming / oficial, 4) AS cobertura) ORDER BY dia) AS dias
  )),
  CONCAT(PREFIXO_SIMULADO, 'conciliacao_', FORMAT_DATE('%Y%m', DIA_INICIO)),
  TIMESTAMP_SUB(AGORA, INTERVAL 5 MINUTE)
FROM por_dia;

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
