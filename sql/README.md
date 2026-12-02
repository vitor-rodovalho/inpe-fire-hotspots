# SQL

Tudo o que roda no BigQuery, no dataset `focos`. Cada pasta é uma camada, e os
arquivos são numerados pela ordem de execução. Todos rodam com `run_sql.sh`,
que troca os marcadores (`{{DATASET}}`, `{{DATA_CORTE}}`...) pelos valores de
`config.env`:

```bash
bash sql/run_sql.sh sql/silver/01_silver_focos_historico.sql
SOMENTE_MOSTRAR=1 bash sql/run_sql.sh arquivo.sql   # Imprime o SQL final, sem rodar
DRY_RUN=1 bash sql/run_sql.sh arquivo.sql           # Estima os bytes lidos, sem rodar
```

Os arquivos que criam tabelas terminam com uma consulta de conferência.


## Ordem de execução

| # | Arquivo | Cria | Depende de | Quem consome |
|---|---|---|---|---|
| 1 | `bronze/01_external_tables.sql` | `ext_focos_mensal`, `ext_manifesto` (externas) | CSVs no bucket | Bronze |
| 2 | `bronze/02_bronze_focos_mensal.sql` | `bronze_focos_mensal` | 1 | Silver, `satelites` |
| 3 | `bronze/03_check_bronze.sql` | (conferência contra o manifesto) | 2 | - |
| 4 | `reference/01_satelites.sql` | `satelites` | 2 | Gold, limiar, Dataflow, API |
| 5 | `reference/02_limiar_frp.sql` | `limiar_frp` vazia | - | Dataflow |
| 6 | `model/exploracao_limiar.py --gravar` | preenche `limiar_frp` | 2, 4, 5 | Gold, Dataflow |
| 7 | `streaming/01` a `03` | `silver_focos_streaming`, `streaming_erros`, `gold_agregados_janela` | - | Dataflow grava |
| 8 | `silver/01_silver_focos_historico.sql` | `silver_focos_historico` | 2 | View |
| 9 | `silver/02_vw_focos_unificada.sql` | `vw_focos_unificada` (view) | 7, 8 | Gold, demo, previsões |
| 10 | `gold/01_gold_treino.sql` | `gold_treino` | 4, 6, 9 | Modelo |
| 11 | `silver/03_check_silver.sql` | (conferência) | 8 | - |
| 12 | `modelo/01_modelo_foco_intenso.sql` | `modelo_foco_intenso` (boosted tree, registrado no Vertex AI) | 10 | Previsões, API (export) |
| 13 | `modelo/02_baseline_logistica.sql` | `baseline_logistica` | 10 | Avaliação |
| 14 | `modelo/03_avaliacao.sql`, `04_roc_curve.sql` e `05_importancia_variaveis.sql` | (métricas do mês de teste e importância das variáveis) | 12, 13 | `docs/model_metrics.md`, `docs/model_results.md` |
| 15 | `streaming/04_silver_colunas_inferencia.sql` | colunas da inferência na `silver_focos_streaming` | 7 | Dataflow grava, views |
| 16 | `ops/` | `inferencias_reprocessadas`, `ops_saude`, `ops_replays` | - | DAGs do Airflow gravam, views |
| 17 | `gold/02_vw_previsoes.sql` | `vw_previsoes` (previsão da API gravada pelo Dataflow ou pela reinferência) | 4, 6, 15, 16 | Monitoramento, janelas, demo |
| 18 | `gold/03_vw_monitoramento.sql` | `vw_monitoramento` (acertos por hora) | 17 | Painel, demo (`demo/08`) |
| 19 | `gold/04_vw_previsoes_janela.sql` | `vw_previsoes_janela` (Gold com a previsão por janela de 1 h e estado) | 17 | Painel |
| 20 | `gold/05_vw_painel_focos_recentes.sql` | `vw_painel_focos_recentes` (focos das últimas 24 h, para o mapa) | 15, 16 | Painel |
| 21 | `gold/06_vw_desempenho_inferencia.sql` | `vw_desempenho_inferencia` (latências e taxa de falha por minuto) | 15 | Painel |
| 22 | `gold/07_vw_saude_atual.sql` e `08_vw_saude_historico.sql` | `vw_saude_atual`, `vw_saude_historico` | 16 | Painel |

O limiar (passo 6) e o modelo (passos 12 a 14) foram gravados no Trabalho 2;
veja `model/README.md`. O `model/treino_avaliacao.py` roda os passos 12 a 14
com dry run antes e grava as métricas. Os passos 15 e 16 criam o que o
Dataflow com inferência e as DAGs do Airflow gravam; as views de 17 a 22 só
leem, e o painel (`frontend/`) lê apenas elas.

```bash
bash sql/run_sql.sh sql/bronze/01_external_tables.sql sql/bronze/02_bronze_focos_mensal.sql sql/bronze/03_check_bronze.sql
bash sql/run_sql.sh sql/reference/01_satelites.sql sql/reference/02_limiar_frp.sql
bash sql/run_sql.sh sql/streaming/*.sql
bash sql/run_sql.sh sql/silver/01_silver_focos_historico.sql
bash sql/run_sql.sh sql/silver/02_vw_focos_unificada.sql
bash sql/run_sql.sh sql/gold/01_gold_treino.sql
bash sql/run_sql.sh sql/silver/03_check_silver.sql
bash sql/run_sql.sh sql/modelo/*.sql   # Modelo: confira antes com DRY_RUN=1
bash sql/run_sql.sh sql/streaming/04_silver_colunas_inferencia.sql sql/ops/*.sql
bash sql/run_sql.sh sql/gold/0[2-8]_vw_*.sql   # Views do Trabalho Final (criar view não lê dados)
```

Depois de mudar `satelites` ou `limiar_frp`, reinicie o job do Dataflow
(`pipeline/drain.sh` e `pipeline/deploy.sh`), que lê as duas ao subir. Depois
de mudar o limiar, recrie também a Gold de treino.

Rodar de novo é seguro. A Bronze, a Silver histórica, as referências e a Gold
são recriadas inteiras, e as tabelas do streaming usam `CREATE TABLE IF NOT
EXISTS`, então nunca perdem o que o Dataflow gravou.


## Teste com carga menor

`DATASET_TESTE=focos_teste` manda tudo para outro dataset, sem tocar no `focos`.
`sql/teste/01_amostra_bronze.sql` copia uma amostra da Bronze (ago e set/2026,
10% dos focos) e as tabelas `satelites` e `limiar_frp` para lá, e o resto da
ordem acima roda sobre ela. O passo a passo, com os comandos e o que conferir em cada etapa, está
em [docs/passo_a_passo_batch.md](../docs/passo_a_passo_batch.md).

Para as views do Trabalho Final e o painel, `sql/teste/02_dados_final.sql`
preenche no `focos_teste` o que viria do Dataflow com inferência e das DAGs:
dois dias reais da Silver de streaming (07 e 08/10) com as colunas da
inferência (probabilidade do `ML.PREDICT` do modelo real, arredondada como a
API faz), focos com `falha_api`, sem inferência e recuperados pela
reinferência, e 24 h de `ops_saude` com uma queda da API, nas unidades da
`focos_saude`. As tabelas são as de `sql/streaming/` e `sql/ops/`, criadas
antes; o script só troca os próprios dias e as linhas de `ops_saude` com
`dag_run_id` `simulado__...`, sem apagar o que o job de teste da Frente A e as
DAGs com `teste = true` gravam no mesmo dataset. Os horários são deslocados
para as últimas 6 horas, para o mapa ter o que mostrar; rodar de novo renova os
dados (menos de US$ 0,002).

```bash
DATASET_TESTE=focos_teste bash sql/run_sql.sh \
  sql/streaming/01_silver_focos_streaming.sql sql/streaming/04_silver_colunas_inferencia.sql \
  sql/ops/*.sql sql/teste/02_dados_final.sql
DATASET_TESTE=focos_teste bash sql/run_sql.sh sql/gold/0[2-8]_vw_*.sql
DATASET_TESTE=focos_teste bash frontend/run_local.sh
```

As consultas que usam o modelo ou a `gold_treino` (`demo/08`, `demo/09`) os
leem de `{{DATASET_ORIGEM}}`, que é o dataset de `config.env` mesmo no modo
teste.


## Camadas

**Bronze (`bronze/`).** Os CSVs mensais como vieram, tudo como texto, com o
nome do arquivo e o instante da carga. Nada é corrigido aqui.
`04_data_profile.sql` é o teste de dados (A1).

**Silver (`silver/`, `streaming/`).** Duas tabelas com o mesmo esquema: as 16
colunas do INPE tipadas, mais `data_deteccao`, `origem`, `publicado_em` e
`ingerido_em`. As duas são particionadas por `data_deteccao`, com filtro
obrigatório. A histórica é escrita por este SQL, e a de streaming pelo Dataflow.
As regras de limpeza são as mesmas nas duas (veja `docs/contracts.md`), e os
motivos de descarte do SQL usam os mesmos textos do Beam.

A `vw_focos_unificada` junta as duas pela data de corte (`DATA_CORTE`):
histórico antes, streaming a partir dela. Ela deduplica de novo o lado do
streaming, porque o Pub/Sub pode repetir mensagens. Um filtro de data na view
chega às partições das duas tabelas.

**Referências (`reference/`).** `satelites` (satélite para tipo de órbita,
calculada da Bronze) e `limiar_frp` (percentil 90 do FRP por órbita nos meses
de treino, gravado com `model/exploracao_limiar.py --gravar`).

**Gold (`gold/`, `streaming/03`).** `gold_treino` tem as variáveis do modelo, o
rótulo `foco_intenso` e o `conjunto` (treino de out/2025 a ago/2026, teste em
set/2026). As variáveis são calculadas como na API (`api/app/features.py`), e o
conjunto é o mesmo que `model/sinal_modelo.py` montou na etapa C2.
`gold_agregados_janela` é gravada pelo Dataflow, e para ler é preciso ficar com
a gravação mais recente de cada janela (veja `docs/contracts.md`).
`vw_previsoes` junta a cada foco de streaming a previsão da API: a que o
Dataflow gravou ao chamar `POST /predict/lote` ou, quando a API falhou, a que a
DAG `focos_reinferencia` recuperou em `inferencias_reprocessadas`. Ela separa os
focos com FRP (`uso = 'avaliacao'`, com o rótulo real) dos sem FRP
(`uso = 'estimativa'`), e nenhuma consulta soma os dois. No Trabalho 2 ela
rodava `ML.PREDICT`; as colunas antigas continuam com os mesmos nomes.
`vw_monitoramento` mede, por hora de ingestão, a acurácia, a precisão e o
recall nos focos com FRP. `vw_previsoes_janela` é a Gold com a previsão por
janela de 1 h da detecção e estado; ela complementa a `gold_agregados_janela`,
que o Dataflow grava antes do passo de inferência (o lote para a API perde o
horário do evento que as janelas usam). `vw_painel_focos_recentes`,
`vw_desempenho_inferencia`, `vw_saude_atual` e `vw_saude_historico` alimentam o
painel. Todas recalculam a cada consulta e acompanham o que o Dataflow e as
DAGs gravam.

**Modelo (`modelo/`).** `01` treina o `modelo_foco_intenso` (boosted
tree do BigQuery ML) nos focos de treino da `gold_treino` e o registra no Vertex
AI; `02` treina a regressão logística usada como baseline; `03` e `04` avaliam
no mês de teste (com o ROC AUC exato); `05` mostra a importância das variáveis.
O `model/treino_avaliacao.py` roda `01` a `04` com dry run e grava
`docs/model_metrics.md`; a explicação das escolhas está em `model/README.md`.


## Consultas da demo e evidências

| Pasta | Arquivo | Mostra |
|---|---|---|
| `demo/` | `01` a `05` | Streaming: focos por minuto, latência, agregados, conferência da Gold e erros |
| `demo/` | `06_count_by_origin.sql` | Focos por origem na view unificada |
| `demo/` | `07_streaming_last_days.sql` | Focos de streaming por dia, nos últimos 3 dias |
| `demo/` | `08_model_monitoring.sql` | A previsão da API nos focos de streaming com FRP, contra o mês de teste |
| `demo/` | `09_paridade_producao.sql` | Paridade em produção: probabilidade da API gravada na Silver contra o `ML.PREDICT` nos mesmos focos |
| `demo/` | `10_desempenho_inferencia.sql` | Números do slide: latência ponta a ponta e da API (p50, p95), vazão, `falha_api` e recuperados |
| `evidence/` | `01` a `05` | Evidências do streaming (notebook 02) |
| `evidence/` | `06_bytes_one_day.sql`, `07_bytes_whole_period.sql` | Bytes lidos com e sem filtro de data (rodar com `DRY_RUN=1`) |

Os resultados do batch ficam em [docs/batch_evidence.md](../docs/batch_evidence.md).
