# Contratos

Nomes e formatos utilizados pelo projeto. Mudar qualquer item exige avisar
quem consome. Os valores concretos ficam em `config.env`.

## Recursos na GCP

| Recurso | Nome | Constante em `config.env` |
|---|---|---|
| Região de tudo | `us-central1` | `REGIAO` |
| Bucket | `gs://<PROJECT_ID>-data` | `BUCKET` |
| Dataset BigQuery | `focos` | `DATASET` |
| Tópico Pub/Sub | `focos-replay` | `TOPICO` |
| Assinatura do Dataflow | `focos-replay-dataflow` | `ASSINATURA` |
| Job do Dataflow | `focos-streaming` | `DATAFLOW_JOB` |
| Serviço do Cloud Run | `api-foco-intenso` | `CLOUD_RUN_SERVICO` |
| Conta de serviço do Dataflow | `sa-dataflow-focos` | `SA_DATAFLOW` |
| Conta de serviço da API | `sa-api-foco-intenso` | `SA_API` |
| Data de corte batch/streaming | `2026-10-01` | `DATA_CORTE` |
| Segredo com o token da API (Secret Manager) | `api-foco-intenso-token` | `SEGREDO_API_TOKEN` |
| Cloud Run Job de download | `job-download-inpe` | `JOB_DOWNLOAD` |
| Cloud Run Job de replay | `job-replay-focos` | `JOB_REPLAY` |
| Conta de serviço dos Jobs | `sa-jobs-focos` | `SA_JOBS` |
| Tópico de teste do replay (o Dataflow de produção não lê) | `focos-replay-teste` | `TOPICO_TESTE` |
| Assinatura do tópico de teste (nenhum Dataflow lê) | `focos-replay-teste-leitura` | `ASSINATURA_TESTE` |
| Assinatura do job de teste do Dataflow (criada por `pipeline/template_run.sh --teste`) | `focos-replay-teste-dataflow` | - |
| Job de teste do Dataflow (`pipeline/template_run.sh --teste`) | `focos-streaming-teste` | `DATAFLOW_JOB` + `-teste` |
| Painel (Streamlit no Cloud Run) | `app-focos-painel` | `CLOUD_RUN_PAINEL` |
| Conta de serviço do painel | `sa-painel-focos` | `SA_PAINEL` |
| VM do Airflow | `vm-airflow-focos` (`e2-standard-2`, `us-central1-a`) | `VM_AIRFLOW` |
| Conta de serviço do Airflow | `sa-airflow-focos` | `SA_AIRFLOW` |
| Segredos do alerta por e-mail (Secret Manager) | `alerta-smtp`, `alerta-destinatarios` | `SEGREDO_ALERTA_SMTP`, `SEGREDO_ALERTA_DESTINATARIOS` |
| Flex Template do Dataflow | `gs://<BUCKET>/dataflow/templates/focos-streaming.json` | `DATAFLOW_TEMPLATE` |
| Dataset de testes (modo teste do `run_sql.sh`) | `focos_teste` | `DATASET_TESTE` na linha de comando |
| Imagem do Flex Template (no `ARTIFACT_REPO`) | `focos-streaming` | `DATAFLOW_IMAGEM` |

Pastas do bucket: `raw/mensal/`, `raw/diario/`, `raw/manifesto/`,
`dataflow/tmp/`, `dataflow/staging/`, `modelos/foco_intenso/`.


## Mensagem do Pub/Sub (replay -> Dataflow)

Um foco por mensagem.

**Corpo:** JSON com as 16 chaves do CSV do INPE, com os nomes originais e os
valores como vieram (texto, sem limpeza), mais `publicado_em`.

```json
{
  "id": "a1b2c3", "lat": "-9.51", "lon": "-56.20",
  "data_hora_gmt": "2026-09-30 18:40:00", "satelite": "GOES-19",
  "municipio": "ALTA FLORESTA", "estado": "MATO GROSSO", "pais": "Brasil",
  "municipio_id": "5100250", "estado_id": "51", "pais_id": "33",
  "numero_dias_sem_chuva": "21", "precipitacao": "0.0", "risco_fogo": "0.97",
  "bioma": "Amazônia", "frp": "35.2",
  "publicado_em": "2026-10-16T18:00:00.123+00:00"
}
```

**Atributos (obrigatórios):**

| Atributo | Conteúdo | Para quê |
|---|---|---|
| `id` | O mesmo `id` do corpo | Deduplicação |
| `ts_evento` | Horário da detecção em RFC 3339, por exemplo `2026-09-30T18:40:00Z` | Tempo do evento nas janelas do Beam |

Sem `ts_evento` (ou com valor fora do formato) o Dataflow não consegue ler a
mensagem. O replay nunca deve voltar no tempo com o job ligado: passados os
10 minutos da deduplicação, os focos repetidos entram de novo na Silver e nos
agregados.

**Cópias inválidas de teste:** com `--fracao-invalidas`, o replay publica, além
do foco real, uma cópia estragada dele com o atributo `id` terminado em
`-invalida`. Nenhum foco real é substituído.

**Arquivo local (teste sem nuvem):** `replay_pubsub.py --saida` grava as mesmas
mensagens num `.jsonl`, uma por linha, como
`{"data": "<corpo>", "attributes": {"id": "...", "ts_evento": "..."}}`.
`pipeline/run_local.sh --offline` lê esse arquivo.


## Regras de limpeza (iguais no SQL da Silver e no Beam)

- Aparar espaços de todos os campos.
- Vazio e `-999` viram `NULL` em todas as colunas numéricas.
- `data_deteccao = DATE(data_hora_gmt)`, que é a coluna de partição.
- `origem` = `'batch'` ou `'streaming'`.

Rejeitados pelo streaming (vão para `streaming_erros` com o motivo): JSON
quebrado, campo obrigatório ausente (`id`, `lat`, `lon`, `data_hora_gmt`,
`satelite`, `estado`), número ou data que não se converte, coordenada fora do
Brasil e `risco_fogo` fora de 0 a 1.

Um satélite fora da tabela `satelites` não é motivo de rejeição: o foco entra
na Silver e conta em `qtd_focos` e `frp_medio`, mas não em `qtd_intensos`,
porque sem a órbita não há limiar para comparar. O Dataflow conta esses focos
no contador `satelite_fora_da_tabela`.


## Tabelas de Streaming (criadas em `sql/streaming/`)

| Tabela | Partição | Uma linha por |
|---|---|---|
| `silver_focos_streaming` | `data_deteccao` (filtro obrigatório) | Foco válido |
| `streaming_erros` | `DATE(recebido_em)` | Mensagem rejeitada |
| `gold_agregados_janela` | `DATE(inicio_janela)` (filtro obrigatório) | Janela de 1 h, estado e gravação (vale a mais recente) |

Na `gold_agregados_janela`, o Dataflow grava o total de uma janela de novo
sempre que chegam focos atrasados dela, e mais uma vez ao drenar o job. Para
ler, fique com a linha de `calculado_em` mais recente de cada janela e estado:
`QUALIFY ROW_NUMBER() OVER (PARTITION BY inicio_janela, estado ORDER BY calculado_em DESC) = 1`.

A `silver_focos_streaming` começa com as mesmas colunas da
`silver_focos_historico`, na mesma ordem: as 16 colunas do INPE tipadas, mais
`data_deteccao`, `origem`, `publicado_em` e `ingerido_em`. No fim, ela tem as 6
colunas da inferência (seção seguinte). A `vw_focos_unificada` lê só as
colunas comuns às duas Silvers.


## Inferência no streaming (Trabalho Final)

O Dataflow chama `POST /predict/lote` num ramo próprio depois do
`Deduplicar`, em lotes de até `API_TAMANHO_LOTE` focos ou `API_ESPERA_LOTE_S`
segundos, e grava a previsão junto do foco na `silver_focos_streaming`. O ramo
das janelas de 1 h sai antes do lote e continua como no Trabalho 2: a
`gold_agregados_janela` não muda.

Colunas acrescentadas à `silver_focos_streaming` (`sql/streaming/04_silver_colunas_inferencia.sql`):

| Coluna | Tipo | Conteúdo |
|---|---|---|
| `probabilidade_intenso` | FLOAT64 | Da API; nulo se `status_inferencia` não for `ok` |
| `previsto_intenso` | BOOL | Da API (limiar 0,5) |
| `versao_modelo` | STRING | Da API |
| `status_inferencia` | STRING | `ok`, `satelite_desconhecido`, `entrada_invalida` ou `falha_api` |
| `inferido_em` | TIMESTAMP | Quando a resposta da API chegou no Dataflow |
| `latencia_inferencia_ms` | FLOAT64 | Duração da chamada do lote que levou este foco |

`status_inferencia` nulo quer dizer "ainda sem inferência" (focos gravados no
Trabalho 2). Com `falha_api`, o foco entra na Silver com a previsão nula e
nunca é descartado. A `silver_focos_historico` e a `vw_focos_unificada` não
ganham essas colunas: a previsão é só do streaming.

### Flex Template (`pipeline/`)

`pipeline/template_build.sh` publica o template em `DATAFLOW_TEMPLATE`, com a
imagem `DATAFLOW_IMAGEM` no `ARTIFACT_REPO`. Os parâmetros são os de
`pipeline/metadata.json`, com `_` no nome: o Dataflow confere o pedido contra
esse arquivo, então quem inicia o job usa exatamente estes nomes.

| Parâmetro | Obrigatório | Padrão |
|---|---|---|
| `projeto` | Sim | - |
| `api_url` | Sim | - (a URL do Cloud Run, a mesma de `url_api` em `infra/common.sh`) |
| `dataset` | Não | `focos` (`DATASET`) |
| `assinatura` | Não | `focos-replay-dataflow` (`ASSINATURA`) |
| `api_segredo` | Não | `api-foco-intenso-token` (`SEGREDO_API_TOKEN`). É o nome do segredo, nunca o token |
| `api_tamanho_lote` | Não | `200` (`API_TAMANHO_LOTE`), no máximo 500 |
| `api_espera_lote_s` | Não | `2` (`API_ESPERA_LOTE_S`) |
| `api_timeout_s` | Não | `10` (`API_TIMEOUT_S`) |
| `api_tentativas` | Não | `3` (`API_TENTATIVAS`) |

No Dataflow, as tabelas `satelites` e `limiar_frp` vêm sempre do BigQuery, por
isso `referencias` não é parâmetro do template.

Ambiente do job: `serviceAccountEmail` = `SA_DATAFLOW`, `machineType` =
`DATAFLOW_MAQUINA`, `numWorkers` = 1, `maxWorkers` = `DATAFLOW_MAX_WORKERS`,
`diskSizeGb` = `DATAFLOW_DISCO_GB`, `enableStreamingEngine` = true, e
`tempLocation` e `stagingLocation` no bucket. O pedido completo está em
`pipeline/template_run.sh`.

Com `--teste`, o `template_run.sh` sobe o job `focos-streaming-teste`, que lê o
tópico de teste pela assinatura `focos-replay-teste-dataflow` e grava no
`focos_teste`. Serve para testar com a API real sem gastar um dia do tópico de
produção. O `pipeline/deploy.sh` sobe o mesmo pipeline sem o template, como
atalho para quem está mexendo no código.


## Operação (criadas em `sql/ops/`, gravadas pelo Airflow)

| Tabela | Partição | Uma linha por | Quem grava |
|---|---|---|---|
| `inferencias_reprocessadas (id, data_deteccao, probabilidade_intenso, previsto_intenso, versao_modelo, reprocessado_em, status_inferencia)` | `data_deteccao` | Foco recuperado | DAG `focos_reinferencia`, com `MERGE` por `id` |
| `ops_saude (verificacao, status, valor, detalhe, dag_run_id, verificado_em)` | `DATE(verificado_em)` (filtro obrigatório) | Verificação feita | DAGs `focos_saude` e `focos_reprocessamento_batch` |
| `ops_replays (dia, mensagens, publicado_em, dag_run_id, resultado)` | - | Dia publicado no tópico de produção | DAG `focos_ingestao_diaria` |

A reinferência grava numa tabela separada, e não na Silver, porque o BigQuery
recusa DML em linhas que ainda estão no buffer de streaming.
`ops_saude.status` é `ok`, `alerta` ou `falha`; `verificacao` é `api_health`,
`dataflow_estado`, `pubsub_fila`, `silver_frescor`, `taxa_falha_api`,
`job_download`, `job_replay` ou `conciliacao_streaming`.

Acréscimos ao manifesto (colunas no fim da tabela, que quem não usa pode
ignorar; `sql/ops/02` e `03` as acrescentam também a uma tabela que já exista
com o esquema do manifesto, como a do `sql/teste/02_dados_final.sql`):

- `inferencias_reprocessadas.status_inferencia`: o status que a API devolveu
  ao item (`ok`, `satelite_desconhecido` ou `entrada_invalida`). Os que não são
  `ok` ficam gravados com a previsão nula, para não serem reenviados todo dia.
  Quem lê a previsão usa só as linhas com probabilidade (a `vw_previsoes` já faz isso).
- `ops_replays.resultado`: `sucesso` ou `falha`. Um replay que caiu no meio
  também é registrado e nunca é repetido sozinho. Os dias que os replays do
  Trabalho 2 já tinham publicado entram com `dag_run_id = 'carga_inicial'`
  (`sql/ops/02`): sem isso, a DAG publicaria esses dias de novo.

As consultas que só as DAGs usam ficam em `sql/ops/consultas/`, para
`bash sql/run_sql.sh sql/ops/*.sql` criar só as três tabelas.

### Verificações gravadas em `ops_saude`

| `verificacao` | `valor` | Regra do `status` |
|---|---|---|
| `api_health` | Milissegundos do `GET /health` (timeout de 30 s) | HTTP 200 = `ok`; senão `falha` |
| `dataflow_estado` | 1 = job `focos-streaming` ativo, 0 = não | Sempre `ok` (desligar é uma escolha); quem acusa problema é a fila |
| `pubsub_fila` | Mensagens não entregues na assinatura `focos-replay-dataflow` | Vazia = `ok`; com mensagens e job desligado = `falha`; job rodando e mensagem mais antiga acima de `SAUDE_FILA_IDADE_MAX_S` = `alerta` |
| `silver_frescor` | Minutos que a Silver parou antes do fim da publicação (0 se acompanhou até o fim), nos dias publicados nas últimas 24 h | Sem replay recente ou job desligado = `ok`; nenhum foco na Silver ou acima de `SAUDE_FRESCOR_MAX_MIN` = `falha` |
| `taxa_falha_api` | Fração de `falha_api` na última hora | Acima de `SAUDE_TAXA_FALHA_MAX` = `falha`; sem as colunas de inferência = `ok` com o motivo no detalhe |
| `job_download` | Horas desde o último download com sucesso | Última execução falhou = `falha`; acima de `SAUDE_DOWNLOAD_MAX_H` = `alerta` |
| `job_replay` | Horas desde a última execução com sucesso | Última execução falhou = `falha` |
| `conciliacao_streaming` | Cobertura média (focos na Silver / no arquivo mensal) dos dias publicados | Pior dia: 95% ou mais = `ok`, 80% a 95% = `alerta`, abaixo = `falha` |

O e-mail de alerta sai só quando o status de uma verificação muda: passa a
`falha` (`[focos][FALHA]`) ou sai de `falha` (`[focos][OK]`).

### Argumentos que as DAGs mandam aos Cloud Run Jobs

| DAG | Job | Argumentos |
|---|---|---|
| `focos_ingestao_diaria` | `job-download-inpe` | `--tipo diario --inicio <dia - INGESTAO_DIAS_DOWNLOAD + 1> --fim <dia>` |
| `focos_ingestao_diaria` | `job-replay-focos` | `--inicio <dia> --fator <INGESTAO_FATOR_REPLAY>`, e `--topico focos-replay-teste` no modo teste |
| `focos_reprocessamento_batch` | `job-download-inpe` | `--tipo mensal --inicio <AAAA-MM>` |

Ninguém publica no tópico de produção à mão: só a `focos_ingestao_diaria`,
que consulta e grava `ops_replays`.

### Como a `focos_ligar_ambiente` sobe o Dataflow

Se o arquivo `DATAFLOW_TEMPLATE` existe (publicado por
`pipeline/template_build.sh`), sobe pelo Flex Template; se não, roda
`pipeline/deploy.sh` e passa a usar o template sozinha quando ele for
publicado. No template, ela faz o mesmo pedido do `pipeline/template_run.sh`
(sem `--teste`), montado em `orchestration/dags/comum/config.py`:

- `jobName`: `DATAFLOW_JOB`;
- `parameters`, com os nomes do `pipeline/metadata.json` (com `_`, tabela da
  seção [Flex Template](#flex-template-pipeline)): `projeto`, `dataset`,
  `assinatura`, `api_url` (a URL fixa do Cloud Run, a mesma de `url_api` em
  `infra/common.sh`), `api_segredo`, `api_tamanho_lote`, `api_espera_lote_s`,
  `api_timeout_s` e `api_tentativas` (do `config.env`). `referencias` não vai:
  não é parâmetro do template, e no Dataflow as referências vêm do BigQuery.
  `orchestration/tests/test_config_sql.py` confere cada nome, valor e
  obrigatório contra o `pipeline/metadata.json`: parâmetro novo no template
  entra também no `config.py`;
- `environment`: o mesmo ambiente da seção Flex Template.

A `focos_desligar_ambiente` drena pelo prefixo `DATAFLOW_JOB`, então desliga
também o job de teste `focos-streaming-teste`.


## Views do painel e dos slides (criadas em `sql/gold/`)

O painel (`frontend/`) lê só estas views.

| View | Uma linha por | Para quê |
|---|---|---|
| `vw_previsoes` | Foco de streaming com previsão | Previsão do Dataflow ou, na falta dela, da reinferência (`fonte_previsao`). `uso = 'avaliacao'` (com FRP e `real_intenso`) ou `'estimativa'` (sem FRP); nunca somar as duas. Foco sem previsão fica fora |
| `vw_monitoramento` | Hora de ingestão | Acurácia, precisão e recall da previsão da API nos focos com FRP |
| `vw_previsoes_janela` | Janela de 1 h da detecção e estado | Gold com a previsão: focos, previstos intensos, probabilidade média e intensos reais (só com FRP) |
| `vw_painel_focos_recentes` | Foco que chegou nas últimas 24 h | Mapa; inclui os sem previsão (`fonte_previsao = 'sem_previsao'`) |
| `vw_desempenho_inferencia` | Minuto de `inferido_em` | Latência ponta a ponta (`publicado_em` até `inferido_em`) e da API, p50 e p95, e taxa de `falha_api` |
| `vw_saude_atual` | Verificação | Última linha de cada `verificacao` em `ops_saude`, com `atrasada` |
| `vw_saude_historico` | Linha de `ops_saude` | Últimas 24 h, para a linha do tempo do painel |


## Referências (criadas em `sql/reference/`, depois da carga da Bronze)

- `satelites (satelite, tipo_orbita, max_horas_num_dia, dias_com_focos,
  primeiro_dia, ultimo_dia, gerado_em)`: gerada da Bronze, com a órbita
  classificada pela quantidade de horas com focos num mesmo dia
  (`geoestacionario` ou `polar`). Lida pelo Dataflow ao subir e pela API.
- `limiar_frp (tipo_orbita, limiar, percentil, calculado_em)`: lida pelo Dataflow ao subir.

Depois de mudar uma delas, reinicie o job (`pipeline/drain.sh` e
`pipeline/deploy.sh`).


## API REST (Cloud Run, `api/`)

**Autenticação:** `POST /predict` e `POST /predict/lote` exigem
`Authorization: Bearer <token>`; sem ele ou com token errado, 401. O token fica
no Secret Manager, segredo `api-foco-intenso-token` (`SEGREDO_API_TOKEN`). O
Cloud Run lê com `--set-secrets`; o Dataflow, o Airflow e o painel leem pela
biblioteca do Secret Manager, com a própria conta de serviço. Cópia pessoal em
`config.local.env`, fora do Git. `GET /health` e `/docs` são abertos.

**`POST /predict/lote`** (usado pelo Dataflow): até 500 focos por requisição,
cada um com o `id` e a entrada de `/predict`. A linha da Silver pode ir como
está, inclusive com o horário `"2026-10-14 18:42:00.000000 UTC"`. A resposta tem
um item por foco, na mesma ordem:

```json
{"versao_modelo": "foco_intenso_v1", "itens": [
  {"id": "462370da-1a75-3870-bab6-b6ec778974a0", "status": "ok",
   "probabilidade_intenso": 0.8123, "intenso": true, "erro": null},
  {"id": "abc", "status": "satelite_desconhecido",
   "probabilidade_intenso": null, "intenso": null, "erro": "Satélite fora da tabela satelites: SATELITE-X"}
]}
```

`status` por item: `ok`, `satelite_desconhecido` ou `entrada_invalida` (sem
`id`, coordenada fora do Brasil, `risco_fogo` fora de 0 a 1, bioma
desconhecido, campo obrigatório faltando). `erro` vem sempre, nulo quando
`ok`. Um item ruim não derruba o lote. O lote inteiro só recebe 422 com corpo
malformado: sem `focos`, não é lista, lista vazia, mais de 500 itens ou item
que não é objeto.

**Entrada de `POST /predict`:** as variáveis conhecidas no momento da
detecção, com os nomes da Silver. O FRP não entra, então a API aceita foco real
ou hipotético. Campos a mais são ignorados.

```json
{"satelite": "NOAA-20", "data_hora_gmt": "2026-10-14T18:42:00Z", "lat": -9.51, "lon": -56.20,
 "bioma": "Amazônia", "numero_dias_sem_chuva": 21, "precipitacao": 0.0, "risco_fogo": 0.97}
```

**Saída:** `{"probabilidade_intenso": 0.81, "intenso": true, "versao_modelo": "foco_intenso_v1"}`.
`GET /health` devolve `{"status": "ok", "versao_modelo": "..."}`.

Erro 422 para satélite fora de `satelites`, coordenada fora do Brasil,
`risco_fogo` fora de 0 a 1 ou bioma desconhecido. Clima vazio ou `-999` vira
nulo, como na Silver. O bioma é opcional: ausente ou vazio vira nulo, que o
modelo trata como a categoria `_null_filler`. `intenso` usa o limiar de
decisão de 0,5, o mesmo do `ML.PREDICT`.

**Variáveis do modelo (iguais na Gold e na API):** `lat`, `lon`,
`hora = EXTRACT(HOUR FROM data_hora_gmt)`, `mes = EXTRACT(MONTH FROM data_hora_gmt)`
(em GMT), `tipo_orbita` (de `satelites`), `bioma`, `numero_dias_sem_chuva`,
`precipitacao`, `risco_fogo`.

**Pacote do modelo** em `gs://<BUCKET>/modelos/foco_intenso/v1/`: os
arquivos do `EXPORT MODEL` de `focos.modelo_foco_intenso` (`model.bst` e
`assets/`, com a ordem das variáveis, as médias e os vocabulários) mais
`manifest.json` (versão, arquivo do Booster, limiar de decisão),
`satelites.json` e `model.json`, gravados por `api/montar_pacote_v1.py`. A
API monta o vetor como o `ML.PREDICT`: categóricas como índice no vocabulário
e nulo numérico como a média do treino. Detalhes em
[api/README.md](../api/README.md#como-o-modelo-responde-igual-ao-bigquery).

**Arquivo de paridade** `model/paridade.jsonl`: 50 focos do mês de teste lidos
da Silver, um por linha, como
`{"grupo", "id", "frp", "foco": {entrada da API}, "prob_bigquery", "intenso_bigquery"}`.
