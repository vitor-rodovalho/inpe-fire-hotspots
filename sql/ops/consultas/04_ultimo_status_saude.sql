-- =============================================================================
-- Operação: a última linha de cada verificação em ops_saude.
--
-- A DAG focos_saude compara o status novo com este, para mandar e-mail só
-- quando ele muda. A vw_saude_atual da Frente D pode ser esta mesma consulta
-- dentro de um CREATE OR REPLACE VIEW, sem mudar nada.
--
-- Janela de 35 dias: a conciliacao_streaming é mensal, então a busca cobre um
-- mês com folga (as outras verificações são de 15 em 15 min). O número fica
-- escrito no filtro, e não num DECLARE, para a consulta servir também de view
-- e para o filtro de partição obrigatório ser reconhecido.
--
-- Executar: bash sql/run_sql.sh sql/ops/consultas/04_ultimo_status_saude.sql
-- =============================================================================

SELECT verificacao, status, valor, detalhe, dag_run_id, verificado_em
FROM `{{DATASET}}.ops_saude`
WHERE DATE(verificado_em) >= DATE_SUB(CURRENT_DATE(), INTERVAL 35 DAY)
QUALIFY ROW_NUMBER() OVER (PARTITION BY verificacao ORDER BY verificado_em DESC) = 1
ORDER BY verificacao;
