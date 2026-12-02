-- =============================================================================
-- Histórico da saúde do ecossistema nas últimas 24 horas: todas as linhas de
-- ops_saude do período, para o painel desenhar a linha do tempo de cada
-- verificação (quando ficou em 'falha' ou 'alerta' e quando voltou a 'ok').
--
-- Acrescentada ao contrato da seção 7.5 do manifesto: o painel só lê views, e
-- a vw_saude_atual guarda apenas a última linha de cada verificação.
--
-- O filtro de partição lê dois dias (hoje e ontem), o mínimo que cobre 24 h.
--
-- Executar: bash sql/run_sql.sh sql/gold/08_vw_saude_historico.sql
-- =============================================================================

CREATE OR REPLACE VIEW `{{DATASET}}.vw_saude_historico`
OPTIONS (description = 'Linhas de ops_saude das últimas 24 h, para a linha do tempo do painel')
AS
SELECT verificacao, status, valor, detalhe, dag_run_id, verificado_em
FROM `{{DATASET}}.ops_saude`
WHERE DATE(verificado_em) >= DATE_SUB(CURRENT_DATE(), INTERVAL 1 DAY)
  AND verificado_em >= TIMESTAMP_SUB(CURRENT_TIMESTAMP(), INTERVAL 24 HOUR);
