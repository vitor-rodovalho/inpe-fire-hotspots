# Evidências da orquestração

As 6 DAGs rodando contra os serviços reais, na VM `vm-airflow-focos`, na
primeira rodada completa de 03/12/2026. Os horários estão em UTC (no horário
de Brasília, 3 horas a menos). As execuções saem de
`airflow dags list-runs` na VM; os números, das consultas de cada seção.

Resumo:

- o replay de um dia novo (06/11, 26.650 focos) foi disparado pelo Airflow,
  publicado e conferido na Silver em 5 min 52 s;
- os 1.002.079 focos do Trabalho 2, que chegaram sem previsão, foram
  recuperados pela reinferência;
- o arquivo mensal de novembro bateu com o streaming em 99,36%.


## 1. Execuções das DAGs

```
gcloud compute ssh vm-airflow-focos --zone=us-central1-a --command='cd /opt/focos/inpe-fire-hotspots/orchestration && sudo docker compose exec -T airflow-scheduler airflow dags list-runs focos_saude --limit 6'
```

| DAG | Execução (início, UTC) | Duração | Resultado |
|---|---|---|---|
| `focos_saude` | Agendada a cada 15 min: 8 execuções, de 00:28 a 02:00 | 17 a 26 s | `success` em todas |
| `focos_ingestao_diaria` (automática) | `scheduled__2026-12-02T10:00`, 00:27:03, logo depois de a VM ligar | 2 min 49 s | `success`, sem publicar: o Dataflow ainda estava desligado e o portão `pode_publicar` pulou o replay |
| `focos_ingestao_diaria` (produção, `dia = 2026-11-06`) | Manual, 01:22:11 | 5 min 52 s | `success`: 26.650 focos publicados às 01:26:45 e conferidos na Silver |
| `focos_reinferencia` | Agendada (00:27:15) e manuais (01:26:28 e 01:31:33) | 6 min 12 s; 2 min 34 s; 16 s | `success` nas três; 1.002.079 focos recuperados (seção 4) |
| `focos_reprocessamento_batch` (`mes = 2026-11`) | `scheduled__2026-11-05T12:00`, 00:27:15 | 3 min 57 s | `success`; conciliação `ok` (seção 6) |
| `focos_ligar_ambiente` | Manual, 00:48:55 | 20 min 30 s | `failed`: o operador acrescentou um sufixo ao nome do job (`focos-streaming-682ef975`), e o sensor, que procura o nome exato, esgotou a espera. Corrigido com `append_job_name=False` (PR #23) |
| `focos_ligar_ambiente` | Manual, 01:18:23 | 4 min 29 s | `success`: job `focos-streaming` rodando |
| `focos_desligar_ambiente` | Ainda não executada nesta coleta (02:15) | | |

As DAGs agendadas têm `catchup=False`: ao ligar a VM, cada uma roda uma vez
pelo último horário perdido. Foi o que aconteceu às 00:27 com a ingestão, a
reinferência e o reprocessamento. A ingestão com `teste = true` não foi
executada; a de produção percorre o mesmo caminho e publica de verdade.


## 2. Histórico da saúde

```sql
SELECT verificacao, status, COUNT(*) AS linhas, MIN(verificado_em) AS primeira, MAX(verificado_em) AS ultima
FROM `focos.ops_saude`
WHERE DATE(verificado_em) >= DATE_SUB(CURRENT_DATE(), INTERVAL 3 DAY)
GROUP BY verificacao, status
ORDER BY verificacao, status;
```

| Verificação | Status | Linhas | Primeira | Última |
|---|---|---|---|---|
| `api_health` | ok | 8 | 00:28:00 | 02:00:14 |
| `conciliacao_streaming` | ok | 1 | 00:31:09 | 00:31:09 |
| `dataflow_estado` | ok | 8 | 00:28:00 | 02:00:14 |
| `job_download` | ok | 8 | 00:28:00 | 02:00:14 |
| `job_replay` | ok | 8 | 00:28:00 | 02:00:14 |
| `pubsub_fila` | ok | 8 | 00:28:00 | 02:00:14 |
| `silver_frescor` | ok | 7 | 00:28:00 | 01:45:14 |
| `silver_frescor` | falha | 1 | 02:00:14 | 02:00:14 |
| `taxa_falha_api` | ok | 8 | 00:28:00 | 02:00:14 |

A janela cobre 1 h 32 min de 03/12, o tempo que a VM ficou ligada até esta
coleta.

A falha da `silver_frescor` às 02:00 foi um alarme falso da regra desta
coleta, que media os minutos do último foco na Silver até a hora da
verificação. O replay de 06/11 terminou às 01:26 UTC, o job continuou ligado sem
nada novo para gravar, e a verificação das 02:00 passou dos 20 min
(`SAUDE_FRESCOR_MAX_MIN`). Depois dela, a regra passou a medir quanto a Silver
parou antes do fim da publicação. Com a regra nova, essa verificação daria
`ok`, com atraso de 0 min (teste `test_frescor_depois_do_replay_continua_ok`).


## 3. Alerta por e-mail

```sql
SELECT verificado_em, status, detalhe FROM (
  SELECT verificado_em, status, detalhe, LAG(status) OVER (ORDER BY verificado_em) AS anterior
  FROM `focos.ops_saude`
  WHERE DATE(verificado_em) >= '2026-12-02' AND verificacao = 'api_health')
WHERE anterior IS NULL OR status != anterior
ORDER BY verificado_em;
```

A `api_health` ficou `ok` nas 8 execuções (`HTTP 200 {"status":"ok","versao_modelo":"foco_intenso_v1"}`):
nesta coleta, a `focos_saude` ainda não tinha sido disparada com
`simular_falha = true`. Esse teste é feito no ensaio e na demo, e mostra o
`[focos][FALHA] api_health` chegando e, na execução agendada seguinte, o
`[focos][OK]`.

O e-mail sai quando uma verificação muda de estado. Nesta rodada, a mudança da
`silver_frescor` de `ok` para `falha` às 02:00:14 (seção 2) é uma dessas
mudanças.


## 4. Falhas da API e recuperação pela reinferência

```sql
-- Focos com e sem status de inferência no streaming
SELECT COUNT(*) AS focos, COUNTIF(status_inferencia = 'falha_api') AS falha_api,
       COUNTIF(status_inferencia IS NULL) AS sem_status
FROM `focos.silver_focos_streaming`
WHERE data_deteccao >= DATE '2026-10-01';

-- O que a focos_reinferencia recuperou, por status e por dia de execução
SELECT DATE(reprocessado_em) AS execucao, status_inferencia, COUNT(*) AS focos
FROM `focos.inferencias_reprocessadas`
WHERE data_deteccao >= DATE '2026-10-01'
GROUP BY execucao, status_inferencia
ORDER BY execucao, status_inferencia;
```

| Medida | Focos |
|---|---|
| Silver de streaming desde 01/10 | 1.028.729 |
| Com status gravado pelo Dataflow (o dia 06/11, publicado pelo Airflow) | 26.650 |
| Com `falha_api` | 0 |
| Sem status (os do Trabalho 2, publicados antes do passo `Inferir`) | 1.002.079 |
| Recuperados pela `focos_reinferencia` em 03/12, todos com status `ok` | 1.002.079 |

Os focos sem status são os 35 dias da carga inicial (seção 5), e a
reinferência deu previsão a todos eles. A `vw_previsoes` junta as duas fontes:
vale a previsão do Dataflow e, na falta dela, a da reinferência. Com o teto de
700 mil focos por execução (`REINFERENCIA_MAX_FOCOS`), o volume pediu mais de
uma execução.


## 5. Replays registrados

```sql
SELECT dia, mensagens, publicado_em, dag_run_id, resultado
FROM `focos.ops_replays`
ORDER BY dia;
```

| Origem | Dias | Mensagens | Resultado |
|---|---|---|---|
| Carga inicial (Trabalho 2) | 35, de 01/10 a 04/11 | 1.002.079 | registrados como `carga_inicial` |
| `focos_ingestao_diaria`, `manual__2026-12-03T01:22:11` | 06/11 | 26.650 | `sucesso`, publicado às 01:26:45 |

A ingestão recusa publicar de novo qualquer dia desta tabela: republicar
duplicaria focos.


## 6. Conciliação do arquivo mensal com o streaming

```sql
SELECT status, valor AS cobertura_media, detalhe, verificado_em
FROM `focos.ops_saude`
WHERE DATE(verificado_em) >= DATE_SUB(CURRENT_DATE(), INTERVAL 35 DAY)
  AND verificacao = 'conciliacao_streaming'
ORDER BY verificado_em DESC
LIMIT 1;
```

Status `ok`, cobertura média de 99,36%, verificada às 00:31:09 pela
`focos_reprocessamento_batch` no arquivo mensal de novembro. Os dias de
novembro publicados no streaming até então eram 4:

| Dia | Arquivo oficial | Streaming | Cobertura |
|---|---|---|---|
| 01/11 | 26.214 | 26.214 | 100% |
| 02/11 | 17.628 | 17.175 | 97,43% |
| 03/11 | 14.938 | 14.938 | 100% |
| 04/11 | 13.423 | 13.423 | 100% |


## 7. Custo por dia de cada peça ligada

Estimativas dos READMEs. O valor real de 02 e 03/12 sai em Faturamento >
Relatórios, agrupado por serviço; o faturamento leva até um dia para aparecer.

| Peça | Estimativa | Fonte |
|---|---|---|
| VM do Airflow (`e2-standard-2`) | Uns US$ 1,60 por dia ligada | `orchestration/README.md` |
| Dataflow (1 worker `n1-standard-2`) | US$ 0,20 a 0,30 por hora ligado | `pipeline/README.md` |
| Cloud Run (API, Jobs e painel) | Centavos, por uso, com 0 instâncias mínimas fora da apresentação | `README.md` |
| BigQuery (painel) | No máximo uns US$ 0,11 por hora de painel aberto, dentro de 1 TiB gratuito por mês | `frontend/README.md` |
