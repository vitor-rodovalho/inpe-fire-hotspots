-- =============================================================================
-- Operação: o dia já foi publicado no tópico de produção?
--
-- A DAG focos_ingestao_diaria recusa publicar um dia que aparece aqui, com
-- qualquer resultado (inclusive 'falha').
--
-- Parâmetro: @dia DATE
-- =============================================================================

SELECT COUNT(*) AS registros
FROM `{{DATASET}}.ops_replays`
WHERE dia = @dia;
