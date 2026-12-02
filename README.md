# Focos de calor do INPE: streaming com inferência, orquestração e painel na GCP

Trabalho Final de Processamento de Dados Massivos. Dado um foco de calor
detectado por satélite (dados públicos do INPE), estimamos a probabilidade de
ele ser **intenso** (FRP acima do percentil 90 da sua órbita) com o que se sabe
no momento da detecção.

O Trabalho 2 montou o batch, o streaming e a API com o modelo. O Final liga as
peças: **o Dataflow chama a API no Cloud Run para cada lote de focos** e grava a
previsão junto do foco nas camadas Silver e Gold, **um Apache Airflow dispara e
vigia o ecossistema**, e **um painel em Streamlit mostra tudo ao vivo**.

| Peça | Onde |
|---|---|
| API do modelo | `https://api-foco-intenso-21360820866.us-central1.run.app` ([documentação](https://api-foco-intenso-21360820866.us-central1.run.app/docs)) |
| Painel | `https://app-focos-painel-21360820866.us-central1.run.app` (publicado por `frontend/deploy.sh`) |
| Airflow | Só por túnel SSH: `bash orchestration/infra/tunel.sh` e `http://localhost:8080` |
| Slides da apresentação | [docs/entrega/trabalho_final_pdm.html](docs/entrega/trabalho_final_pdm.html) (baixar e abrir no navegador; as setas trocam de slide) |
| Projeto GCP | `inpe-fire-hotspots`, região `us-central1`, dataset `focos` |

## Arquitetura

```mermaid
flowchart LR
    INPE[("INPE<br/>CSV mensais e diários")]

    subgraph airflow["Airflow 3 numa VM (vm-airflow-focos)"]
        dIngestao["focos_ingestao_diaria"]
        dBatch["focos_reprocessamento_batch"]
        dReinf["focos_reinferencia"]
        dSaude["focos_saude<br/>a cada 15 min"]
        dLiga["focos_ligar_ambiente<br/>focos_desligar_ambiente"]
    end

    subgraph cloudrun["Cloud Run"]
        jDown["Job job-download-inpe"]
        jReplay["Job job-replay-focos"]
        api["API api-foco-intenso<br/>POST /predict/lote"]
        painel["Painel app-focos-painel<br/>Streamlit"]
    end

    gcs[("Cloud Storage<br/>raw/mensal, raw/diario")]
    pubsub[["Pub/Sub<br/>focos-replay"]]

    subgraph dataflow["Dataflow focos-streaming (Apache Beam)"]
        limpar["Validar, Limpar,<br/>Deduplicar"]
        janela["Janela de 1 h<br/>por estado"]
        inferir["Inferir<br/>lotes de até 200"]
    end

    subgraph bq["BigQuery, dataset focos"]
        bronze[("Bronze<br/>bronze_focos_mensal")]
        silverH[("Silver<br/>silver_focos_historico")]
        silverS[("Silver<br/>silver_focos_streaming<br/>+ previsão")]
        goldJ[("Gold<br/>gold_agregados_janela")]
        goldT[("Gold<br/>gold_treino")]
        modelo["BigQuery ML<br/>modelo_foco_intenso"]
        ops[("ops_saude, ops_replays,<br/>inferencias_reprocessadas")]
        views["Views Gold<br/>vw_previsoes, vw_previsoes_janela,<br/>vw_monitoramento, vw_saude_atual..."]
    end

    INPE --> jDown --> gcs
    gcs --> jReplay --> pubsub --> limpar
    limpar --> janela --> goldJ
    limpar --> inferir
    inferir <-->|"lote JSON, token"| api
    inferir --> silverS
    gcs --> bronze --> silverH --> goldT --> modelo
    modelo -->|"EXPORT MODEL"| api
    silverS --> views
    ops --> views
    views --> painel
    painel -.->|"simulador"| api

    dIngestao -.->|"dispara"| jDown
    dIngestao -.->|"dispara"| jReplay
    dBatch -.->|"recarrega"| bronze
    dReinf -.->|"focos com falha_api"| api
    dReinf --> ops
    dSaude -.->|"vigia"| api
    dSaude -.->|"vigia"| limpar
    dSaude --> ops
    dLiga -.->|"sobe e drena"| dataflow
```

**O caminho de um foco:**

1. A DAG `focos_ingestao_diaria` dispara o Cloud Run Job `job-download-inpe`,
   que guarda o CSV diário do INPE no bucket, e depois o `job-replay-focos`, que
   publica um foco por mensagem no Pub/Sub. O replay só acontece com o Dataflow
   ligado e para um dia que ainda não está em `ops_replays`: repetir um dia
   duplicaria focos.
2. O Dataflow valida, limpa e deduplica. Daí saem dois ramos. As **janelas de
   1 h** pelo horário da detecção vão para a `gold_agregados_janela`, como no
   Trabalho 2. O passo **`Inferir`** junta os focos em lotes (até 200 focos ou
   2 s), chama `POST /predict/lote` na API e grava cada foco na Silver com
   `probabilidade_intenso`, `previsto_intenso`, `status_inferencia`,
   `inferido_em` e `latencia_inferencia_ms`.
3. Se a API falhar depois de 3 tentativas com espera exponencial, o foco entra
   na Silver com `status_inferencia = 'falha_api'`, sem previsão, e nunca é
   perdido. A DAG `focos_reinferencia` recupera esses focos depois, em
   `inferencias_reprocessadas`.
4. As views da Gold juntam as duas previsões e alimentam o painel: o mapa ao
   vivo, os agregados por estado, os acertos do modelo e a saúde do
   ecossistema.
5. A DAG `focos_saude` confere a cada 15 minutos a API, o Dataflow, a fila do
   Pub/Sub, o frescor da Silver, a taxa de falha da API e os Jobs, grava em
   `ops_saude` e manda e-mail quando um status muda.

O batch continua como no Trabalho 2: os arquivos mensais (out/2025 a set/2026)
passam por Bronze, Silver e Gold e treinam o modelo (boosted tree do BigQuery
ML, ROC AUC 0,725 no mês de teste), exportado para a API. A data de corte
`2026-10-01` separa o batch (antes) do streaming (depois).

## Camadas Medallion

| Camada | Batch | Streaming |
|---|---|---|
| Bronze | `bronze_focos_mensal`: os CSVs mensais como vieram, tudo texto | A mensagem do Pub/Sub (16 colunas do CSV + `publicado_em`) |
| Silver | `silver_focos_historico` | `silver_focos_streaming`, com a previsão da API; `streaming_erros` com os rejeitados |
| Gold | `gold_treino` (variáveis e rótulo do modelo) | `gold_agregados_janela` (Dataflow); `vw_previsoes_janela` (previsão por janela de 1 h e estado) |
| Consultas | `vw_focos_unificada` junta as duas Silver | `vw_previsoes`, `vw_monitoramento`, `vw_painel_focos_recentes`, `vw_desempenho_inferencia`, `vw_saude_atual`, `vw_saude_historico` |

Os nomes, colunas e formatos de tudo estão em [docs/contracts.md](docs/contracts.md),
e a ordem de execução do SQL em [sql/README.md](sql/README.md).

## Decisões

| Decisão | Por quê |
|---|---|
| A API recebe **lotes** (`POST /predict/lote`, até 500 focos), nunca um foco por requisição | O replay publica centenas de focos por segundo; um lote por vez corta requisições e custo. Um foco ruim não derruba o lote: cada item volta com o próprio `status` |
| O ramo das janelas de 1 h sai **antes** do `Inferir` | Juntar focos em lotes tira deles o horário do evento que as janelas usam. A previsão por janela sai da `vw_previsoes_janela`, calculada da Silver pelo horário da detecção |
| A reinferência grava numa **tabela separada** e a view junta as duas | O BigQuery recusa `UPDATE` e `MERGE` em linhas ainda no buffer de streaming |
| O modelo é **exportado** para a API, que responde em memória | Sem chamar um endpoint do Vertex AI a cada requisição: latência baixa e nenhuma máquina ligada parada. A paridade com o `ML.PREDICT` é conferida em produção (`sql/demo/09_paridade_producao.sql`) |
| Airflow 3 numa **VM** com Docker Compose, não Cloud Composer | O Composer custa uns US$ 10 a 15 por dia; a VM, uns US$ 1,60, e é desligável. As DAGs são as mesmas nos dois |
| Geradores como **Cloud Run Jobs** disparados pelo Airflow | O Airflow dispara e confere o status de cada execução, sem ninguém rodar script à mão |
| O painel **só lê views** do BigQuery | O painel não depende do pipeline para existir, e cada view já traz o filtro de partição |
| Tabelas particionadas por dia com **filtro obrigatório** | Nenhuma consulta lê a tabela inteira por engano; um dia de streaming custa uma fração do período (`sql/evidence/06` e `07`) |

| Tabela | Partição | Cluster |
|---|---|---|
| `bronze_focos_mensal` | mês de referência | `nome_arquivo` |
| `silver_focos_historico`, `silver_focos_streaming` | `data_deteccao` (filtro obrigatório) | `estado`, `satelite` |
| `gold_agregados_janela` | dia de `inicio_janela` (filtro obrigatório) | `estado` |
| `streaming_erros` | dia de `recebido_em` | - |
| `inferencias_reprocessadas` | `data_deteccao` | - |
| `ops_saude` | dia de `verificado_em` | - |

## Como rodar

Recomendado no **Cloud Shell**, que tem `gcloud`, `bq` e Python. Todas as
constantes ficam em [config.env](config.env); valores pessoais e o token da
API, em `config.local.env` (fora do Git, veja `config.local.env.example`).
Cada script `.sh` pode rodar de novo sem efeito colateral.

| # | Peça | Comando principal | Detalhes |
|---|---|---|---|
| 1 | Projeto, APIs, orçamento, bucket, dataset, contas, Pub/Sub | `bash infra/00_setup_all.sh` | [infra/](infra/) |
| 2 | Token da API, Cloud Run Jobs e permissões | `bash infra/10_segredo_token.sh`, `11_cloud_run_jobs.sh`, `12_permissoes_final.sh` | [ingestion/README.md](ingestion/README.md#cloud-run-jobs-trabalho-final) |
| 3 | Bronze, Silver, Gold, modelo e views | `bash sql/run_sql.sh ...` na ordem de [sql/README.md](sql/README.md) | [model/README.md](model/README.md) |
| 4 | API com o modelo | `bash api/subir_api.sh` | [api/README.md](api/README.md) |
| 5 | Dataflow com o passo `Inferir` | Flex Template em `pipeline/` | [pipeline/README.md](pipeline/README.md) |
| 6 | Airflow e as DAGs | `bash orchestration/infra/vm.sh ligar` (VM com Docker Compose) | [orchestration/README.md](orchestration/README.md) |
| 7 | Painel | `bash frontend/deploy.sh` | [frontend/README.md](frontend/README.md) |

Na operação do dia a dia, o Airflow faz o resto: `focos_ligar_ambiente` sobe o
Dataflow e aquece a API, `focos_ingestao_diaria` traz e publica um dia, e
`focos_desligar_ambiente` drena o job e volta a API para 0 instâncias.

**Sem nuvem:** o download, o replay e o pipeline rodam na máquina, gravando em
`dados/` ([ingestion/README.md](ingestion/README.md#teste-sem-nuvem)).
**Com dados de teste:** `DATASET_TESTE=focos_teste` manda o SQL para outro
dataset, e `sql/teste/02_dados_final.sql` preenche lá focos com previsão e
verificações de saúde para testar as views e o painel sem o pipeline
([sql/README.md](sql/README.md#teste-com-carga-menor)).

```bash
curl -X POST https://api-foco-intenso-21360820866.us-central1.run.app/predict \
  -H "Content-Type: application/json" -H "Authorization: Bearer $API_TOKEN" \
  --data-binary @api/exemplos/foco.json
```

## Estrutura do repositório

```
README.md                  Arquitetura, decisões e como rodar cada peça
config.env                 Todas as constantes do projeto (nomes, região, períodos, lotes)
config.local.env.example   Modelo para valores pessoais e o token (fora do Git)
infra/                     Projeto, APIs, orçamento, bucket, dataset, contas, Pub/Sub, segredo, Jobs, permissões
ingestion/                 Download do INPE e replay para o Pub/Sub; imagem dos Cloud Run Jobs
pipeline/                  Apache Beam no Dataflow: validação, limpeza, janelas e o passo Inferir
api/                       FastAPI no Cloud Run: /predict, /predict/lote, /health; Dockerfile e deploy
orchestration/             Airflow: VM, Docker Compose e as DAGs (dags/*.py)
frontend/                  Painel Streamlit no Cloud Run
sql/
  run_sql.sh               Roda .sql trocando {{MARCADORES}} pelos valores de config.env
  bronze/ silver/ gold/    Camadas Medallion e as views do painel
  reference/               satelites e limiar_frp
  streaming/               Tabelas gravadas pelo Dataflow
  ops/                     Tabelas gravadas pelo Airflow
  modelo/                  CREATE MODEL, avaliação e importância das variáveis
  demo/ evidence/          Consultas da demonstração e evidências
  teste/                   Amostras e dados de teste (dataset focos_teste)
model/                     Exploração, treino, export e paridade do modelo
scripts/                   Chamadas à API usadas na apresentação
notebooks/                 Exploração e evidências; não roda nada em produção
docs/                      Contratos, evidências de cada peça, métricas e roteiro da apresentação
```

## Custos e cuidados

| Peça | Custo aproximado | Como desligar |
|---|---|---|
| Dataflow (1 worker `n1-standard-2`) | US$ 0,20 a 0,30 por hora ligado | DAG `focos_desligar_ambiente` (ou `bash pipeline/drain.sh`) |
| VM do Airflow (`e2-standard-2`) | Uns US$ 1,60 por dia ligada | `bash orchestration/infra/vm.sh parar` |
| Cloud Run (API, Jobs, painel) | Centavos, por uso; 0 instâncias mínimas fora da apresentação | DAG `focos_desligar_ambiente` volta a API para 0 |
| BigQuery | Por bytes lidos; filtro de partição em toda tabela e cache no painel | `DRY_RUN=1` antes de consulta grande |
| Cloud Storage | Alguns GB de CSV | Apagar `raw/` depois da entrega |

O orçamento (`infra/03_budget.sh`) avisa por e-mail em 50%, 90% e 100%, mas
**não desliga nada sozinho**. O roteiro do dia da apresentação, com o que
ligar antes e desligar depois, está em
[docs/checklist_apresentacao.md](docs/checklist_apresentacao.md).
