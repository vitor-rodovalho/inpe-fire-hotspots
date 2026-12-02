# Pipeline de streaming

Consome os focos publicados no Pub/Sub, limpa, pede a previsão de cada foco à
API do Cloud Run, grava e agrega enquanto eles chegam. Apache Beam, executado
no Dataflow.

```
Pub/Sub (focos-replay-dataflow)
  └─ LerPubSub (tempo do evento = atributo ts_evento)
      └─ Validar ──────────────── inválidos ──> streaming_erros
          └─ Limpar (vazio e -999 -> nulo, tipos, data_deteccao)
              └─ Deduplicar por id (10 min)
                  ├─ AgruparEmLotes (200 focos ou 2 s)
                  │   └─ Inferir (POST /predict/lote) ──> API no Cloud Run
                  │       └─ GravarSilver ─────────> silver_focos_streaming
                  └─ Janela1h (pelo horário da detecção)
                      └─ ChavePorEstado - Agregar - LinhaDaJanela
                          └─ GravarAgregados ──> gold_agregados_janela
```


## Organização

| Arquivo | O que tem |
|---|---|
| `main.py` | O grafo do pipeline e as opções de linha de comando |
| `focos_stream/cleaning.py` | Validação e limpeza (Python puro, testável) |
| `focos_stream/aggregation.py` | Contas de cada janela (Python puro, testável) |
| `focos_stream/inference.py` | Chamada da API em lotes, novas tentativas e `falha_api` (sem Beam, testável) |
| `focos_stream/beam_transforms.py` | DoFns e CombineFn que adaptam as funções acima ao Beam |
| `focos_stream/references.py` | Leitura de `satelites` e `limiar_frp` |
| `api_falsa.py` | Dublê da API, que segue o contrato de `/predict/lote`, para o modo sem nuvem e os testes |
| `tests/` | Testes com pytest |
| `run_local.sh`, `deploy.sh`, `drain.sh` | Rodar na máquina (com ou sem nuvem), subir e encerrar no Dataflow |

Todas as constantes ficam no topo de cada arquivo e leem os valores de
`config.env` na raiz do repositório. Quem publica as mensagens no Pub/Sub
fica em `ingestion/`.


## Por que as janelas usam o horário da detecção

O replay acelera o tempo. Uma janela pelo horário de chegada misturaria horas
diferentes de detecção e não significaria nada. Com o horário da detecção
(atributo `ts_evento`), uma janela é uma hora real de fogo, a qualquer
velocidade de replay.


## Inferência pela API

O passo `Inferir` pede a previsão de cada foco à API do Cloud Run
(`POST /predict/lote`) e grava a resposta na Silver, nas colunas
criadas por `sql/streaming/04_silver_colunas_inferencia.sql`:
`probabilidade_intenso`, `previsto_intenso`, `versao_modelo`,
`status_inferencia`, `inferido_em` e `latencia_inferencia_ms`.

**Em lotes, nunca um foco por requisição.** O replay publica centenas de
focos por segundo, e cada requisição tem um custo fixo de rede, token e Cloud
Run. O `GroupIntoBatches.WithShardedKey` fecha um lote com `API_TAMANHO_LOTE`
focos (200) ou depois de `API_ESPERA_LOTE_S` segundos (2), o que vier
primeiro. Assim cada foco espera no máximo uns 2 s pela previsão, e uma
requisição atende até 200 focos. O "sharded" deixa o Dataflow dividir a fila
entre os workers, para ela não virar gargalo.

**Só a Silver passa pela API.** O ramo das janelas sai antes, logo depois da
deduplicação, como no Trabalho 2: juntar os focos em lotes tira deles o
horário do evento que as janelas usam. A previsão por janela fica para a view
`vw_previsoes_janela`, calculada a partir da Silver.

**Falhas não param o pipeline nem descartam focos.** Timeout, queda de
conexão, 429 e 5xx têm até `API_TENTATIVAS` tentativas (3), com espera de 1 s
e depois 2 s. Erros que não melhoram tentando de novo (401, 422) não são
repetidos. Se o lote não for respondido, os focos vão para a Silver com
`status_inferencia = 'falha_api'` e previsão nula, e a DAG
`focos_reinferencia` os recupera depois. Um satélite fora da tabela
volta como `satelite_desconhecido` e uma entrada fora das faixas como
`entrada_invalida`, também com previsão nula.

**Token.** O worker lê o token do Secret Manager (`SEGREDO_API_TOKEN`) com a
própria conta de serviço, na subida. Ele nunca aparece nos parâmetros do job.
Só o modo sem nuvem recebe um token pronto, o falso do dublê.

**Métricas no painel do job** (Dataflow, aba de métricas personalizadas):
`inferencia_lotes`, `inferencia_focos`, `inferencia_falha`,
`inferencia_novas_tentativas` e as distribuições `inferencia_tamanho_lote` e
`inferencia_latencia_lote_ms`.


## Focos atrasados

O Dataflow decide quando gravar uma janela pela marca d'água (watermark), a
estimativa de "já chegou tudo que foi detectado até este horário". Com o
Pub/Sub, quando a fila está vazia, a marca d'água acompanha o relógio real.
Como o replay publica horários do passado, para o Dataflow quase todo foco
chega depois de a janela dele ter fechado.

Por isso a janela aceita focos com até 365 dias de atraso
(`ATRASO_PERMITIDO_SEGUNDOS` em `main.py`). Um minuto depois do primeiro foco
atrasado de uma janela (`ESPERA_GRAVACAO_ATRASADOS_SEGUNDOS`), ela é gravada
com o total acumulado. Se chegarem mais focos dela depois, ela é gravada de
novo, com o novo total, e ao drenar o job pode ser gravada uma última vez.
Então uma janela e estado pode ter mais de uma linha na
`gold_agregados_janela`, e vale a de `calculado_em` mais recente, como fazem
as consultas 03 e 04 de `sql/demo/`.

O replay continua sem poder voltar no tempo com o job ligado, agora por causa
da Silver: depois dos 10 minutos da deduplicação, um foco repetido entra de
novo nela e nos agregados. Antes de repetir um período, drene o job, recrie as
tabelas de `sql/streaming/` e suba o job de novo.


## Como rodar

Há três jeitos, do mais seguro ao real:

| Modo | Lê de | Grava em | Comando |
|---|---|---|---|
| Sem nuvem | `dados/mensagens.jsonl` | `dados/pipeline/*.jsonl` | `bash pipeline/run_local.sh --offline` |
| Na máquina | Assinatura real do Pub/Sub | Tabelas reais do BigQuery | `bash pipeline/run_local.sh` |
| Dataflow | Assinatura real do Pub/Sub | Tabelas reais do BigQuery | `bash pipeline/deploy.sh` |
| Dataflow pelo Flex Template | Assinatura real do Pub/Sub | Tabelas reais do BigQuery | `bash pipeline/template_run.sh` |
| Dataflow pelo Flex Template, em teste | Assinatura do tópico de teste | Dataset `focos_teste` | `bash pipeline/template_run.sh --teste` |

O modo sem nuvem roda em lote, mas passa pelas mesmas etapas (validação,
limpeza, deduplicação, lotes da API e janelas pelo horário da detecção). Ele
sobe o dublê da API (`api_falsa.py`) na própria máquina, com uma probabilidade
falsa tirada do id do foco (`versao_modelo = api_falsa_v1`), e o encerra no
fim. Para ver as novas tentativas e a `falha_api`, faça o dublê errar de
propósito: `API_FALSA_TAXA_FALHA=0.5 bash pipeline/run_local.sh --offline`. É o lugar para
testar mudanças no código sem deixar focos de teste nas tabelas. O passo a
passo, do download ao resultado, está em
[ingestion/README.md](../ingestion/README.md#teste-sem-nuvem).

Os outros dois modos precisam do ambiente criado (`infra/`), das tabelas de
`sql/streaming/` e das de `sql/reference/`, que são geradas depois da carga da
Bronze. Recomendado rodar no Cloud Shell.

```bash
# 1. Ambiente Python (uma vez)
python3 -m venv .venv && source .venv/bin/activate
pip install -r pipeline/requirements-dev.txt

# 2. Testes das regras de validação, limpeza, agregação e inferência
#    (inclui um teste de ponta a ponta do modo sem nuvem, com o dublê da API)
cd pipeline && python -m pytest -q && cd ..

# 3. Rodar na máquina (DirectRunner), lendo o Pub/Sub e gravando no BigQuery reais.
#    Chama a API real, com o token lido do Secret Manager pela sua conta
bash pipeline/run_local.sh
# Para testar sem as tabelas de referência no BigQuery:
#    bash pipeline/run_local.sh --referencias references_example.json
# (os satélites desse JSON são os dos CSVs reais de agosto e setembro de
# 2026. Os limiares são fictícios, só para teste)

# 4. Em outro terminal, publicar focos de teste (5% propositalmente inválidos)
pip install -r ingestion/requirements.txt
bash ingestion/run.sh replay_pubsub --inicio 2026-10-01 \
  --max-mensagens 200 --intervalo-fixo 0.1 --fracao-invalidas 0.05

# 5. Conferir
bash sql/run_sql.sh sql/demo/01_streaming_per_minute.sql sql/demo/05_errors_by_reason.sql

# 6. Subir no Dataflow e, ao terminar, encerrar
bash pipeline/deploy.sh
bash pipeline/drain.sh
```


## Flex Template

O Flex Template guarda o pipeline pronto numa imagem Docker. Quem inicia o job
(o Airflow, ou `template_run.sh`) só precisa do caminho do template e dos
parâmetros, sem ter o código nem o Python na máquina.

| Arquivo | O que tem |
|---|---|
| `Dockerfile` | Imagem base de Flex Template do Google (Python 3.12, já com o Beam e o lançador), o Beam fixado em 2.77.0 e o pacote `focos_stream` |
| `metadata.json` | Parâmetros aceitos pelo template, com validação |
| `template_build.sh` | Constrói a imagem com o Docker do Cloud Shell, envia ao Artifact Registry e grava o template em `DATAFLOW_TEMPLATE` |
| `template_run.sh` | Inicia o job pelo template; `--teste` usa o tópico e o dataset de teste |

```bash
bash pipeline/template_build.sh          # Depois de cada mudança em pipeline/
bash pipeline/template_run.sh            # Produção
bash pipeline/drain.sh                   # Encerra
```

Parâmetros (nomes do `metadata.json`): `projeto` e `api_url` são
obrigatórios; `dataset`, `assinatura`, `api_segredo`, `api_tamanho_lote`,
`api_espera_lote_s`, `api_timeout_s` e `api_tentativas` têm os padrões do
`config.env`. O token nunca é parâmetro: o worker lê o segredo.

Quem inicia o job precisa de `roles/dataflow.developer` no projeto e de
`roles/iam.serviceAccountUser` na conta `SA_DATAFLOW`, porque o job roda com
ela. A conta `SA_DATAFLOW` precisa de `roles/artifactregistry.reader` no
`ARTIFACT_REPO`, para o lançador e os workers baixarem a imagem.


## Teste com a API real, sem tocar na produção

O tópico de produção só recebe dias novos, uma vez cada (a deduplicação lembra
os `id` por apenas 10 minutos). Para testar o job inteiro no Dataflow chamando
a API de verdade, use o modo `--teste`: o job `focos-streaming-teste` lê o
tópico de teste por uma assinatura só dele (`focos-replay-teste-dataflow`,
criada pelo `template_run.sh` na primeira vez) e grava no dataset
`focos_teste`. A assinatura `focos-replay-teste-leitura`, usada para conferir o
replay com pull, continua recebendo tudo: cada assinatura tem a sua cópia.

```bash
# 1. Tabelas do streaming e de referência no focos_teste (uma vez)
DATASET_TESTE=focos_teste bash sql/run_sql.sh sql/streaming/*.sql
bq cp -f inpe-fire-hotspots:focos.satelites inpe-fire-hotspots:focos_teste.satelites
bq cp -f inpe-fire-hotspots:focos.limiar_frp inpe-fire-hotspots:focos_teste.limiar_frp

# 2. Job de teste
bash pipeline/template_run.sh --teste

# 3. Com os workers no ar, publicar no tópico de teste. Fora do tópico de
#    produção, o replay não confere nem grava o estado de "volta no tempo"
bash ingestion/run.sh replay_pubsub --inicio 2026-10-15 --max-mensagens 1000 \
  --intervalo-fixo 0.01 --fracao-invalidas 0.02 --topico focos-replay-teste

# 4. Encerrar
bash pipeline/drain.sh --teste
```


## Custo

O job usa 1 worker `n1-standard-2` com Streaming Engine e disco de 30 GB,
algo como US$ 0,20 a 0,30 por hora ligado (estimativa pela tabela de preços do
Dataflow, a confirmar no teste de 30 minutos). Ligue só nos testes, nos ensaios e
no dia, e sempre termine com `drain.sh`.


## Consultas de conferência

Em `sql/demo/`:

- `01_streaming_per_minute.sql`: focos gravados por minuto de ingestão.
- `02_streaming_latency.sql`: latência `publicado_em -> ingerido_em`.
- `03_recent_aggregates.sql`: últimas janelas gravadas (a linha mais recente de cada janela e estado).
- `04_check_aggregates.sql`: agregados do Dataflow contra a mesma conta em SQL.
- `05_errors_by_reason.sql`: mensagens rejeitadas por motivo.
