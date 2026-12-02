# Evidências da orquestração (Frente C)

Números e prints que mostram as 6 DAGs rodando contra os serviços reais.
Cada seção diz de onde o número sai; os campos com `(a preencher)` são
completados depois das execuções na VM.


## 1. As DAGs verdes

Prints da interface do Airflow (túnel aberto com `bash orchestration/infra/tunel.sh`):

| DAG | Execução | Resultado | Print |
|---|---|---|---|
| `focos_saude` | (a preencher) | (a preencher) | (a preencher) |
| `focos_ingestao_diaria` (teste) | (a preencher) | (a preencher) | (a preencher) |
| `focos_ingestao_diaria` (produção, dia novo) | (a preencher) | (a preencher) | (a preencher) |
| `focos_reinferencia` | (a preencher) | (a preencher) | (a preencher) |
| `focos_reprocessamento_batch` (`mes = 2026-10`) | (a preencher) | (a preencher) | (a preencher) |
| `focos_ligar_ambiente` | (a preencher) | (a preencher) | (a preencher) |
| `focos_desligar_ambiente` | (a preencher) | (a preencher) | (a preencher) |


## 2. Histórico da saúde (pelo menos 24 horas)

```sql
SELECT verificacao, status, COUNT(*) AS linhas, MIN(verificado_em) AS primeira, MAX(verificado_em) AS ultima
FROM `focos.ops_saude`
WHERE DATE(verificado_em) >= DATE_SUB(CURRENT_DATE(), INTERVAL 3 DAY)
GROUP BY verificacao, status
ORDER BY verificacao, status;
```

(a preencher com o resultado)


## 3. Alerta por e-mail

Disparo manual da `focos_saude` com `simular_falha = true`: horário do
disparo, horário de chegada do e-mail `[focos][FALHA] api_health` e do aviso
`[focos][OK]` na execução seguinte.

(a preencher)


## 4. Falhas da API e recuperação pela reinferência

```sql
-- Focos com falha_api no streaming (precisa das colunas da Frente A)
SELECT COUNT(*) AS focos, COUNTIF(status_inferencia = 'falha_api') AS falha_api,
       ROUND(SAFE_DIVIDE(COUNTIF(status_inferencia = 'falha_api'), COUNT(*)) * 100, 3) AS pct_falha_api
FROM `focos.silver_focos_streaming`
WHERE data_deteccao >= DATE '2026-10-01';

-- O que a focos_reinferencia recuperou, por status e por dia de execução
SELECT DATE(reprocessado_em) AS execucao, status_inferencia, COUNT(*) AS focos
FROM `focos.inferencias_reprocessadas`
WHERE data_deteccao >= DATE '2026-10-01'
GROUP BY execucao, status_inferencia
ORDER BY execucao, status_inferencia;
```

(a preencher; o resumo de cada execução também fica no log da tarefa `inferir_e_carregar`)


## 5. Replays registrados

```sql
SELECT dia, mensagens, publicado_em, dag_run_id, resultado
FROM `focos.ops_replays`
ORDER BY dia;
```

(a preencher)


## 6. Conciliação do arquivo mensal com o streaming

```sql
SELECT status, valor AS cobertura_media, detalhe, verificado_em
FROM `focos.ops_saude`
WHERE DATE(verificado_em) >= DATE_SUB(CURRENT_DATE(), INTERVAL 35 DAY)
  AND verificacao = 'conciliacao_streaming'
ORDER BY verificado_em DESC
LIMIT 1;
```

(a preencher)


## 7. Custo por dia de cada peça ligada

Do relatório de faturamento (Faturamento > Relatórios, agrupado por serviço,
filtrado pelos dias de ensaio):

| Peça | Custo por dia ligada |
|---|---|
| VM do Airflow (`e2-standard-2`) | (a preencher) |
| Dataflow (1 worker) | (a preencher) |
| Cloud Run (API e Jobs) | (a preencher) |
| BigQuery | (a preencher) |
