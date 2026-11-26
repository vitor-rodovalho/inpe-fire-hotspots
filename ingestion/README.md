# Ingestão

Os dois caminhos pelos quais os dados do INPE entram no projeto. Os dois
trabalham com os mesmos CSVs e dividem as constantes e a leitura em `common.py`.

| Arquivo | Caminho | O que faz |
|---|---|---|
| `download_inpe.py` | INPE -> Cloud Storage | Baixa os CSVs mensais (histórico, batch) e diários (base do streaming) |
| `replay_pubsub.py` | Cloud Storage -> Pub/Sub | Publica os focos dos diários em ordem de detecção, simulando o tempo real (produtor do streaming) |
| `common.py` | - | Nomes do bucket, das pastas e dos arquivos, e leitura de CSV local ou `gs://` |
| `run.sh` | - | Carrega `config.env` e roda um dos scripts |
| `Dockerfile` | - | Imagem dos dois [Cloud Run Jobs](#cloud-run-jobs-trabalho-final) |

Os dois scripts também rodam sem nuvem nenhuma, gravando numa pasta local.
Veja [Teste sem nuvem](#teste-sem-nuvem).


## Instalação

```bash
pip install -r ingestion/requirements.txt
```

Testes (sem nuvem, com o Pub/Sub simulado):

```bash
cd ingestion && pip install -r requirements-dev.txt && python -m pytest
```


## Download do INPE (`download_inpe.py`)

| Tipo | Período (em `config.env`) | Destino |
|---|---|---|
| Mensal (histórico, batch) | `MES_INICIO` a `MES_FIM` | `gs://<BUCKET>/raw/mensal/` |
| Diário (streaming) | `DIA_INICIO` até `DIA_FIM` (vazio = ontem) | `gs://<BUCKET>/raw/diario/` |

```bash
bash ingestion/run.sh download_inpe --somente-listar   # Mostra o que seria baixado
bash ingestion/run.sh download_inpe                    # Mensal e diário
bash ingestion/run.sh download_inpe --tipo diario      # Só os diários
bash ingestion/run.sh download_inpe --tipo mensal --inicio 2026-08   # Só um mês
```

| Opção | Padrão | Para quê |
|---|---|---|
| `--tipo` | `todos` | `mensal`, `diario` ou `todos` |
| `--inicio`, `--fim` | Período do `config.env`, `--fim` = `--inicio` | Outro período: `AAAA-MM` com `--tipo mensal`, `AAAA-MM-DD` com `--tipo diario` |
| `--destino` | O bucket | Pasta local no lugar do bucket, com as mesmas subpastas |
| `--forcar` | - | Baixa de novo mesmo o que já está no destino |
| `--somente-listar` | - | Mostra o que seria baixado, sem baixar |

Rodar de novo não duplica nada: um arquivo só é baixado outra vez se o
tamanho dele no INPE mudou.

Se o INPE não responder, o script tenta de novo até 4 vezes, com espera
crescente entre as tentativas. Um arquivo que ainda assim falhar aparece como
`[falhou]` e os outros continuam. Depois de 3 falhas seguidas, o script para,
porque o INPE provavelmente está fora do ar. O envio ao bucket vai em pedaços
de 8 MB, e um pedaço que falha é reenviado sozinho. Se a conexão continuar
caindo, o arquivo também aparece como [falhou]. Em qualquer caso, basta rodar o
mesmo comando de novo mais tarde. Se o INPE publicar um arquivo zipado, o script
extrai o CSV antes de enviar. Ao final, ele reescreve
`gs://<BUCKET>/raw/manifesto/arquivos.csv` com o número de linhas de cada
arquivo, que a carga da Bronze usa para conferir se nenhuma linha se perdeu.


### Depois do download: carga da Bronze

```bash
bash sql/run_sql.sh \
  sql/bronze/01_external_tables.sql \
  sql/bronze/02_bronze_focos_mensal.sql \
  sql/bronze/03_check_bronze.sql
```

A carga está certa quando a coluna `situacao` da conferência é `ok` em todos
os arquivos. Com a Bronze carregada, gere as tabelas de referência:

```bash
bash sql/run_sql.sh sql/reference/01_satelites.sql sql/reference/02_limiar_frp.sql
```

O limiar é calculado e gravado pela Frente C (`model/exploracao_limiar.py
--gravar`). A ordem completa está em [sql/README.md](../sql/README.md).

A tabela `satelites` sai da própria Bronze: cada satélite que aparece nos CSVs
é classificado como geoestacionário ou polar pela quantidade de horas com focos
num mesmo dia (detalhes no cabeçalho de `sql/reference/01_satelites.sql`).
Em seguida, `sql/bronze/04_data_profile.sql` mostra os satélites,
a parcela sem FRP e os valores ausentes. A versão completa, com gráficos, está
em `notebooks/01_data_profile.ipynb`.


## Replay para o Pub/Sub (`replay_pubsub.py`)

O INPE não oferece um fluxo de eventos, só arquivos. O replay lê os diários do
bucket, ordena os focos pelo horário da detecção e publica cada um no tópico.
Entre um horário e o seguinte, espera o intervalo real dividido pelo fator de
aceleração. Com o fator padrão (600), uma hora de detecções passa em 6
segundos e um dia inteiro em cerca de 2 minutos e meio.

```bash
# Ver o plano sem publicar: quantos focos, período e duração estimada
bash ingestion/run.sh replay_pubsub --inicio 2026-10-01 --fim 2026-10-03 --somente-contar

# Replay normal (deixe o job do Dataflow ligado antes)
bash ingestion/run.sh replay_pubsub --inicio 2026-10-01 --fim 2026-10-03

# Com cópias inválidas de 2% dos focos, para a tabela streaming_erros
bash ingestion/run.sh replay_pubsub --inicio 2026-10-04 --fracao-invalidas 0.02

# Teste rápido: 200 focos, um a cada 0,1 s, mais 5% de cópias inválidas
bash ingestion/run.sh replay_pubsub --inicio 2026-10-01 --max-mensagens 200 \
  --intervalo-fixo 0.1 --fracao-invalidas 0.05
```

| Opção | Padrão | Para quê |
|---|---|---|
| `--inicio`, `--fim` | (obrigatório), `--fim` = `--inicio` | dias lidos de `raw/diario/` |
| `--arquivos` | - | CSVs locais ou `gs://` no lugar dos dias |
| `--fator` | 600 | Aceleração do tempo |
| `--espera-maxima` | 5 s | Teto de uma espera, para madrugadas sem foco não travarem a demo |
| `--intervalo-fixo` | - | Ignora o tempo real e espera um intervalo fixo entre mensagens |
| `--max-mensagens` | - | Para depois de N focos |
| `--fracao-invalidas` | 0 | Fração dos focos que ganha também uma cópia estragada (veja abaixo) |
| `--somente-contar` | - | Mostra o plano sem publicar |
| `--permitir-voltar` | - | Aceita um período anterior ao último publicado |
| `--saida` | - | Grava as mensagens num arquivo `.jsonl` em vez de publicar |
| `--topico` | `TOPICO` | Outro tópico. Com `TOPICO_TESTE` (`focos-replay-teste`), testa sem chegar ao Dataflow e sem gravar o estado |

O replay termina com código 1 se alguma mensagem não foi confirmada pelo
Pub/Sub ou se foi interrompido (Ctrl+C, ou SIGTERM quando o Cloud Run Job
estoura o tempo ou é cancelado). Assim o Airflow vê a execução como falha.


### Mensagens inválidas

Com `--fracao-invalidas 0.05`, cerca de 5% dos focos são publicados duas vezes:
primeiro o foco real, intacto, e logo depois uma cópia estragada de propósito
(JSON quebrado, coordenada fora do Brasil ou `risco_fogo` fora de 0 a 1). O foco
real segue para a Silver e para os agregados como qualquer outro, então
nenhum dado se perde. A cópia vai para `streaming_erros`, com o `id` terminado
em `-invalida` nos atributos, o que permite separá-la numa consulta.


### Nunca voltar no tempo

O Dataflow só lembra por 10 minutos os ids que já viu. Se o replay repetir um
período depois disso, os mesmos focos entram de novo na Silver e somam de novo
nos agregados. Por isso o replay guarda o último horário publicado em
`ingestion/.replay_state.json` e se recusa a começar antes dele. Para repetir
um período (por exemplo, num novo ensaio), drene o job, recrie as tabelas do
streaming, suba o job de novo e use `--permitir-voltar`:

```bash
bash pipeline/drain.sh                    # Espere "Drenado" no console antes de seguir
bq rm -f -t focos.silver_focos_streaming
bq rm -f -t focos.streaming_erros
bq rm -f -t focos.gold_agregados_janela
bash sql/run_sql.sh sql/streaming/*.sql   # Recria as 3 tabelas vazias
bash pipeline/deploy.sh
bash ingestion/run.sh replay_pubsub --inicio 2026-10-01 --permitir-voltar
```

Dentro do Cloud Run Job, o estado fica em `/tmp` (variável
`REPLAY_ARQUIVO_ESTADO`) e some a cada execução. Ali, quem impede repetir um
dia é a DAG `focos_ingestao_diaria`, pela tabela `ops_replays`. Por isso
ninguém publica no tópico de produção à mão: para testar, use `--topico
focos-replay-teste`.


## Cloud Run Jobs (Trabalho Final)

Os dois scripts rodam como Cloud Run Jobs, disparados pelo Airflow. Uma
imagem só (`Dockerfile` desta pasta, `JOBS_IMAGEM` em `config.env`) serve aos
dois; o script vem no comando de cada Job, e os argumentos vêm em cada
execução. Criar ou atualizar: `bash infra/11_cloud_run_jobs.sh`, depois de o
dono do projeto rodar `bash infra/12_permissoes_final.sh`, que cria a conta
`sa-jobs-focos` e dá os papéis.

| Job | Script | Argumentos padrão | Novas tentativas | Tempo máximo |
|---|---|---|---|---|
| `job-download-inpe` | `download_inpe.py` | `--tipo diario` (diários desde `DIA_INICIO`) | 2 (é idempotente) | `JOB_DOWNLOAD_TIMEOUT` (30 min) |
| `job-replay-focos` | `replay_pubsub.py` | Nenhum: sem `--inicio`, a execução falha | **0**: repetir duplicaria focos | `JOB_REPLAY_TIMEOUT` (1 h) |

Os argumentos de uma execução substituem os padrões:

```bash
# Baixa um dia (rodar de novo não baixa outra vez)
gcloud run jobs execute job-download-inpe --region=us-central1 --wait \
  --args=--tipo,diario,--inicio,2026-11-25

# Conta os focos de um dia sem publicar
gcloud run jobs execute job-replay-focos --region=us-central1 --wait \
  --args=--inicio,2026-11-25,--somente-contar

# Publica 50 focos no tópico de TESTE e confere as mensagens
gcloud run jobs execute job-replay-focos --region=us-central1 --wait \
  --args=--inicio,2026-11-25,--max-mensagens,50,--intervalo-fixo,0.01,--topico,focos-replay-teste
gcloud pubsub subscriptions pull focos-replay-teste-leitura --limit=5 --auto-ack

# Execuções e logs
gcloud run jobs executions list --job=job-replay-focos --region=us-central1
```

O Airflow (Frente C) manda os argumentos pelo `CloudRunExecuteJobOperator`,
com `overrides={"container_overrides": [{"args": [...]}]}`. A conta
`sa-airflow-focos` precisa de `roles/run.jobsExecutorWithOverrides` nos dois
Jobs e de `roles/run.viewer` para ler o estado das execuções. O script da
Frente C (`orchestration/infra/`) dá esses papéis.


## Teste sem nuvem

Para conferir o download, o replay e o pipeline sem tocar no bucket, no
Pub/Sub nem no BigQuery. Tudo fica na pasta `dados/` (`PASTA_LOCAL` em
`config.env`), que não vai para o Git, e só o download usa a internet. Roda
no WSL, no Linux, no Mac ou no Cloud Shell, sempre a partir da raiz do
repositório.

```bash
python3 -m venv .venv && source .venv/bin/activate
pip install -r ingestion/requirements.txt -r pipeline/requirements-dev.txt

# 1. Um mês e um dia do INPE para dados/raw/ (com manifesto em dados/raw/manifesto/)
bash ingestion/run.sh download_inpe --destino dados --tipo mensal --inicio 2026-08
bash ingestion/run.sh download_inpe --destino dados --tipo diario --inicio 2026-09-30

# 2. Mensagens do dia num arquivo, em vez do Pub/Sub
bash ingestion/run.sh replay_pubsub --arquivos dados/raw/diario/*.csv \
  --fracao-invalidas 0.05 --saida dados/mensagens.jsonl

# 3. Pipeline lendo esse arquivo e gravando as três tabelas em dados/pipeline/
bash pipeline/run_local.sh --offline
```

O que conferir:

- Download: o número de linhas de cada arquivo em `dados/raw/manifesto/arquivos.csv`
  e os CSVs abertos numa planilha. Ao lado de cada CSV, um `.meta.json` guarda de
  onde ele veio. Rodar de novo não baixa o que não mudou.
- Replay: uma mensagem por linha em `dados/mensagens.jsonl`, no formato
  `{"data": "<corpo>", "attributes": {"id": ..., "ts_evento": ...}}`.
- Pipeline: `silver_focos_streaming.jsonl` com um foco por `id` (os repetidos
  somem), `streaming_erros.jsonl` só com as cópias `-invalida` e
  `gold_agregados_janela.jsonl` com uma linha por hora e estado. Os limiares de
  `pipeline/references_example.json` são fictícios, então `qtd_intensos` só
  serve para ver a conta funcionando. A última linha do pipeline conta os
  focos de satélite fora da tabela desse JSON, que entram na Silver mas não
  contam como intensos; com os satélites de hoje, deve dar 0.

No WSL, se o `python3 -m venv` reclamar, instale o pacote com `sudo apt install python3-venv`.
