-- =============================================================================
-- Gold com a previsão por janela: por hora da detecção e estado, quantos focos
-- chegaram, quantos têm previsão da API, quantos a API previu como intensos,
-- a probabilidade média e, só nos focos com FRP, quantos eram intensos de
-- verdade.
--
-- Complementa a gold_agregados_janela, que o Dataflow grava sem a previsão:
-- para chamar a API, o Dataflow junta os focos em lotes, e o lote perde o
-- horário do evento que as janelas do Beam usam. Por isso a previsão por
-- janela é calculada aqui, da Silver, pelo horário da detecção (data_hora_gmt),
-- que é o mesmo critério das janelas do Dataflow.
--
-- Os dois lados nunca se somam (manifesto, seção 7.5):
--   qtd_previstos_intensos   previsão, em todos os focos com previsão
--   qtd_intensos_reais       medido, só nos focos com FRP (uso = 'avaliacao')
--   qtd_previstos_intensos_avaliacao  previsão nos mesmos focos com FRP, para
--                            comparar com qtd_intensos_reais na mesma base
--
-- data_deteccao vem na saída para que um filtro de dia feito sobre a view
-- chegue às partições da Silver.
--
-- Rodar depois da vw_previsoes (sql/gold/02). Rodar de novo só substitui a
-- definição.
--
-- Executar: bash sql/run_sql.sh sql/gold/04_vw_previsoes_janela.sql
-- =============================================================================

CREATE OR REPLACE VIEW `{{DATASET}}.vw_previsoes_janela`
OPTIONS (description = 'Por janela de 1 h da detecção e estado: focos, previsão da API e intensos reais (só com FRP)')
AS
WITH
focos AS (
  SELECT
    data_deteccao,
    TIMESTAMP_TRUNC(data_hora_gmt, HOUR) AS inicio_janela,
    estado,
    COUNT(*) AS qtd_focos
  FROM (
    SELECT data_deteccao, data_hora_gmt, estado
    FROM `{{DATASET}}.silver_focos_streaming`
    WHERE data_deteccao >= DATE '{{DATA_CORTE}}'
    QUALIFY ROW_NUMBER() OVER (PARTITION BY data_deteccao, id ORDER BY ingerido_em) = 1
  )
  GROUP BY data_deteccao, inicio_janela, estado
),
previsoes AS (
  SELECT
    data_deteccao,
    TIMESTAMP_TRUNC(data_hora_gmt, HOUR) AS inicio_janela,
    estado,
    COUNT(*) AS qtd_com_previsao,
    COUNTIF(previsto_intenso) AS qtd_previstos_intensos,
    AVG(probabilidade_intenso) AS prob_media,
    COUNTIF(uso = 'avaliacao') AS qtd_com_frp,
    COUNTIF(real_intenso) AS qtd_intensos_reais,
    COUNTIF(uso = 'avaliacao' AND previsto_intenso) AS qtd_previstos_intensos_avaliacao
  FROM `{{DATASET}}.vw_previsoes`
  GROUP BY data_deteccao, inicio_janela, estado
)
SELECT
  f.data_deteccao,
  f.inicio_janela,
  TIMESTAMP_ADD(f.inicio_janela, INTERVAL 1 HOUR) AS fim_janela,
  f.estado,
  f.qtd_focos,
  IFNULL(p.qtd_com_previsao, 0) AS qtd_com_previsao,
  IFNULL(p.qtd_previstos_intensos, 0) AS qtd_previstos_intensos,
  p.prob_media,
  IFNULL(p.qtd_com_frp, 0) AS qtd_com_frp,
  IFNULL(p.qtd_intensos_reais, 0) AS qtd_intensos_reais,
  IFNULL(p.qtd_previstos_intensos_avaliacao, 0) AS qtd_previstos_intensos_avaliacao
FROM focos AS f
LEFT JOIN previsoes AS p USING (data_deteccao, inicio_janela, estado);
