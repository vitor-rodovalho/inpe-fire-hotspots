# Orquestração com Airflow (Frente C)

Um Apache Airflow 3 numa VM do Compute Engine que **dispara** os geradores
(Cloud Run Jobs), **reprocessa** o batch, **recupera** previsões que
faltaram, **vigia** a saúde do ecossistema a cada 15 minutos (com alerta por
e-mail) e **liga e desliga** o ambiente para controlar o custo.

| Pasta ou arquivo | O que tem |
|---|---|
| `dags/` | As 6 DAGs (`.py`), exportadas como o enunciado pede |
| `dags/comum/` | Código comum: configuração, SQL, alertas, regras de saúde, chamada à API |
| `tests/` | Testes com `pytest` (regras, SQL, API simulada e carga das DAGs) |
| `infra/` | Scripts da conta de serviço, dos segredos, da VM, dos usuários e do túnel |
| `Dockerfile`, `docker-compose.yaml` | Airflow 3.4.0 com LocalExecutor e Postgres |
| `../sql/ops/` | Tabelas `ops_saude`, `ops_replays` e `inferencias_reprocessadas` |
| `../sql/ops/consultas/` | Consultas que só as DAGs rodam (com parâmetros `@dia`, `@mes`...) |


## As DAGs

| DAG | Quando | O que faz |
|---|---|---|
| `focos_ingestao_diaria` | Todo dia às 10h UTC, e manual com `dia` | Baixa o dia (sempre, para o INPE não apagar), espera o arquivo, publica no Pub/Sub só se o Dataflow estiver rodando e o dia não estiver em `ops_replays`, registra e confere se chegou na Silver |
| `focos_reprocessamento_batch` | Dia 5 de cada mês, e manual com `mes` | Baixa o mês fechado, recarrega Bronze e Silver histórica com os SQL do repositório, confere a qualidade e concilia o arquivo oficial com o streaming |
| `focos_reinferencia` | Todo dia às 11h UTC | Focos da Silver sem previsão vão para o `/predict/lote` em lotes; o resultado entra em `inferencias_reprocessadas` por `MERGE` |
| `focos_saude` | A cada 15 min | 7 verificações gravadas em `ops_saude`; e-mail quando uma passa a falhar ou volta ao normal |
| `focos_ligar_ambiente` | Manual | Sobe o Dataflow (Flex Template ou `pipeline/deploy.sh`) e põe a API com 1 instância |
| `focos_desligar_ambiente` | Manual | Drena o Dataflow (inclusive o job de teste `focos-streaming-teste`) e volta a API para 0 instâncias |

A documentação de cada uma (o porquê de cada tarefa) está no `doc_md`, que
aparece na interface do Airflow e no topo de cada arquivo.

```mermaid
flowchart LR
  subgraph VM["VM vm-airflow-focos (Airflow 3)"]
    ING[focos_ingestao_diaria]
    BAT[focos_reprocessamento_batch]
    REI[focos_reinferencia]
    SAU[focos_saude]
    LIG[focos_ligar / desligar_ambiente]
  end
  ING -->|executa| JD[job-download-inpe]
  ING -->|executa| JR[job-replay-focos]
  JR --> PS[(Pub/Sub focos-replay)]
  PS --> DF[Dataflow focos-streaming]
  DF -->|/predict/lote| API[API no Cloud Run]
  DF --> SIL[(silver_focos_streaming)]
  BAT -->|executa| JD
  BAT --> BQ[(Bronze e Silver histórica)]
  REI -->|/predict/lote| API
  REI --> INF[(inferencias_reprocessadas)]
  SAU -->|/health, estado, fila, frescor| API & DF & PS & SIL
  SAU --> OPS[(ops_saude)]
  SAU -->|mudança de status| MAIL[e-mail]
  LIG -->|sobe e drena| DF
  LIG -->|instâncias mínimas| API
```

### Decisões que valem para todas

- **Sem Airflow Variables.** As constantes vêm do `config.env` do repositório
  (`dags/comum/config.py`), montado no contêiner. Mudar uma é um commit e um
  `bash orchestration/infra/vm.sh atualizar`. Segredos (token da API, conta
  do Gmail, destinatários) vêm do Secret Manager, lidos dentro das tarefas
  (`dags/comum/segredos.py`).
- **Uma conexão só**, `google_cloud_default`, sem chave
  (`AIRFLOW_CONN_GOOGLE_CLOUD_DEFAULT='google-cloud-platform://'` no compose):
  os operadores usam a conta de serviço da VM, `sa-airflow-focos`.
- **SQL do repositório renderizado em Python** (`dags/comum/sql.py`), com as
  regras do `sql/run_sql.sh`. O Jinja do Airflow apagaria um `{{DATASET}}`
  sem dar erro; aqui sobrar um marcador é erro. Valores de execução (dia,
  mês) vão como parâmetros do BigQuery (`@dia`).
- **Tudo idempotente.** `MERGE` por chave, load jobs que recriam a tabela de
  passagem, `CREATE TABLE IF NOT EXISTS`. A exceção consciente é a
  publicação no Pub/Sub, que **não tem nova tentativa** e é protegida pela
  `ops_replays` (a deduplicação do Dataflow só lembra 10 minutos).
- **Degrada sem quebrar** se uma peça das outras frentes ainda não estiver na
  nuvem: sem as colunas de inferência na Silver
  (`sql/streaming/04_silver_colunas_inferencia.sql`), a `taxa_falha_api` fica
  `ok` com o motivo e a reinferência trata todo foco como "sem previsão". Sem
  o Flex Template publicado (`pipeline/template_build.sh`), a
  `focos_ligar_ambiente` usa o `pipeline/deploy.sh`.
- **Padrões em todas** (`dags/comum/padroes.py`, conferidos por
  `tests/test_dags.py`): `doc_md`, tentativas com espera exponencial,
  `catchup=False`, tags e `on_failure_callback` de alerta.
- **Funciona no Airflow 2.10 também** (`dags/comum/compat.py`), o plano B do manifesto.


## Alertas por e-mail

Conta do Gmail criada só para o projeto, com verificação em duas etapas e
senha de app, pela porta 587 com STARTTLS (o Compute Engine bloqueia a 25).

| Quando | Assunto |
|---|---|
| Uma tarefa de qualquer DAG falha depois das tentativas | `[focos][FALHA] <dag>.<tarefa>` |
| Uma verificação da `focos_saude` passa a `falha` | `[focos][FALHA] <verificações>` |
| Uma verificação sai de `falha` | `[focos][OK] <verificações> de volta ao normal` |

A `focos_saude` só manda e-mail quando o status **muda**, comparando com a
última linha de cada verificação em `ops_saude`: com o ambiente desligado,
ninguém recebe um e-mail a cada 15 minutos. Para a demo, dispare a
`focos_saude` com `simular_falha = true`.


## Como subir (uma vez)

Rode da raiz do repositório, no Cloud Shell ou numa máquina com `gcloud`.

Antes, das outras frentes: a API e os dois Jobs no ar (Frente B:
`api/deploy.sh` e `infra/11_cloud_run_jobs.sh`), as colunas de inferência na
Silver (Frente A: `sql/streaming/04_silver_colunas_inferencia.sql`) e, de
preferência, o Flex Template publicado (Frente A: `pipeline/template_build.sh`).
Nenhum deles impede o Airflow de subir; sem eles, as DAGs que dependem deles
falham ou degradam como descrito acima.

| # | Quem | Comando | Para quê |
|---|---|---|---|
| 1 | Você | Preencher `ALERTA_SMTP_USUARIO`, `ALERTA_SMTP_SENHA_APP` e `ALERTA_DESTINATARIOS` no `config.local.env` e rodar `bash orchestration/infra/02_segredos_alerta.sh` | Segredos do e-mail |
| 2 | Você | `bash sql/run_sql.sh sql/ops/*.sql` (o passo 16 do [sql/README.md](../sql/README.md)) | As 3 tabelas de operação. O `02` registra os dias que o Trabalho 2 já publicou. As consultas das DAGs ficam em `sql/ops/consultas/` e não rodam aqui |
| 3 | **Dono do projeto** | `bash orchestration/infra/01_conta_servico.sh` | Conta `sa-airflow-focos` e papéis (o papel de Editor não concede IAM) |
| 4 | Você | `bash orchestration/infra/03_criar_vm.sh` | VM `e2-standard-2`, sem porta aberta |
| 5 | Você | `gcloud compute ssh vm-airflow-focos --zone us-central1-a -- 'RAMO=main bash -s' < orchestration/infra/04_instalar_airflow.sh` | Docker, repositório, imagem e Airflow (uns 10 min). Mostra a senha do `admin` uma vez |
| 6 | Você | `bash orchestration/infra/05_usuarios_airflow.sh nome1 nome2 nome3 nome4` | Um usuário por integrante |
| 7 | Você | `bash orchestration/infra/tunel.sh` e abrir http://localhost:8080 | Interface, só por túnel SSH |
| 8 | Você | Ativar as DAGs na interface (todas nascem pausadas) | Começar a rodar |

No dia a dia: `bash orchestration/infra/vm.sh ligar|parar|status|atualizar`.

Para testar sem tocar em produção: a `focos_ingestao_diaria` com
`teste = true` publica no tópico `focos-replay-teste` (o Dataflow de produção não lê;
só o job de teste da Frente A, `pipeline/template_run.sh --teste`) e grava no
`focos_teste`; a `focos_reinferencia` com `teste = true` lê e grava
no `focos_teste`. Os dados de teste saem do script da Frente D, e as tabelas
de operação passam por cima dele para ganhar as duas colunas que as DAGs
gravam (`ops_replays.resultado` e `inferencias_reprocessadas.status_inferencia`):

```bash
DATASET_TESTE=focos_teste bash sql/run_sql.sh sql/teste/02_dados_final.sql   # Frente D
DATASET_TESTE=focos_teste bash sql/run_sql.sh sql/ops/*.sql                   # Depois, sempre
```


## Testes

```bash
# Sem Airflow, em qualquer Python (regras, SQL, argumentos, alertas, API simulada)
cd orchestration && pip install pytest requests ruff && python -m pytest && ruff check .

# Com o Airflow, no contêiner (inclui a carga das 6 DAGs e as regras do manifesto)
cd orchestration && cp .env.example .env    # e preencha as chaves
docker compose build
docker compose run --rm airflow-cli python -m pytest /opt/focos/repo/orchestration/tests
docker compose run --rm airflow-cli airflow dags list-import-errors
```

Na VM, uma DAG roda inteira sem o agendador com
`sudo docker compose run --rm airflow-cli airflow dags test focos_saude`.


## Custo

| Peça | Custo | Regra |
|---|---|---|
| VM `e2-standard-2` | Uns US$ 1,60 por dia ligada | Parada fora do período de entrega e apresentação (`vm.sh parar`); com ela parada, nenhuma DAG roda |
| Dataflow | Uns US$ 0,25 por hora | Só entre `focos_ligar_ambiente` e `focos_desligar_ambiente` |
| BigQuery das DAGs | Centavos | Toda consulta com filtro de partição; a `focos_saude` lê só os dias publicados nas últimas 24 h |


## Contratos

Tabelas, verificações, argumentos dos Jobs e parâmetros do Flex Template:
[docs/contracts.md](../docs/contracts.md#operação-frente-c-orchestration-e-sqlops).
Evidências e métricas: [docs/orchestration_evidence.md](../docs/orchestration_evidence.md).
