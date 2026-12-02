-- =============================================================================
-- Monitoramento do modelo em produção: por hora de ingestão, só nos focos de
-- streaming com FRP (uso = 'avaliacao' da vw_previsoes), quantos focos
-- chegaram, quantos eram intensos, quantos a API previu como intensos e a
-- acurácia, a precisão e o recall da previsão.
--
-- A previsão medida é a da API: a que o Dataflow gravou ao chamar
-- POST /predict/lote ou, para os focos em que a API falhou, a que a DAG
-- focos_reinferencia recuperou (vw_previsoes). qtd_reinferencia diz quantos
-- focos de cada hora vieram desse segundo caminho.
--
-- É o que mostra se o modelo se mantém fora do período de treino. A
-- comparação natural é com o mês de teste (set/2026, docs/model_metrics.md),
-- com o mesmo limiar de decisão de 0,5: acurácia 0,650, precisão 0,183 e
-- recall 0,649. Como a probabilidade não é calibrada, a acurácia fica abaixo
-- dos ~89% de quem sempre responde "não intenso", e a probabilidade média fica
-- bem acima da fração real de intensos.
--
-- A hora é a da gravação na Silver (ingerido_em), e não a da detecção: com o
-- replay acelerado, a cada hora de ingestão chegam focos de vários dias.
-- Precisão fica nula numa hora em que o modelo não previu nenhum intenso, e
-- recall numa hora sem nenhum intenso real.
--
-- Executar: bash sql/run_sql.sh sql/gold/03_vw_monitoramento.sql
-- =============================================================================

CREATE OR REPLACE VIEW `{{DATASET}}.vw_monitoramento`
OPTIONS (description = 'Acertos da previsão da API por hora de ingestão, só nos focos de streaming com FRP')
AS
SELECT
  TIMESTAMP_TRUNC(ingerido_em, HOUR) AS hora_ingestao,
  COUNT(*) AS qtd_focos,
  COUNTIF(real_intenso) AS qtd_intensos,
  COUNTIF(previsto_intenso) AS qtd_previstos_intensos,
  COUNTIF(previsto_intenso = real_intenso) / COUNT(*) AS acuracia,
  SAFE_DIVIDE(COUNTIF(previsto_intenso AND real_intenso), COUNTIF(previsto_intenso)) AS precisao,
  SAFE_DIVIDE(COUNTIF(previsto_intenso AND real_intenso), COUNTIF(real_intenso)) AS recall,
  AVG(probabilidade_intenso) AS prob_media,
  COUNTIF(fonte_previsao = 'reinferencia') AS qtd_reinferencia
FROM `{{DATASET}}.vw_previsoes`
WHERE uso = 'avaliacao'
GROUP BY hora_ingestao;
