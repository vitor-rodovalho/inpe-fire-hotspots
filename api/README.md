# API foco intenso (Frente B)

API REST que recebe um foco de calor, real ou hipotético, e devolve a
probabilidade de ele ser intenso. O modelo é o boosted tree do BigQuery ML
(`focos.modelo_foco_intenso`, registrado no Vertex AI), exportado e servido em
FastAPI no Cloud Run como `api-foco-intenso`.

```
POST /predict       Authorization: Bearer <token>
                    {"satelite": "NOAA-20", "data_hora_gmt": "2026-10-14T18:42:00Z", ...}
                 -> {"probabilidade_intenso": 0.7132, "intenso": true, "versao_modelo": "foco_intenso_v1"}
POST /predict/lote  Authorization: Bearer <token>        (até 500 focos, usado pelo Dataflow)
                    {"focos": [{"id": "...", "satelite": "NOAA-20", ...}, ...]}
                 -> {"versao_modelo": "foco_intenso_v1",
                     "itens": [{"id": "...", "status": "ok", "probabilidade_intenso": 0.7132,
                                "intenso": true, "erro": null}, ...]}
GET  /health        {"status": "ok", "versao_modelo": "foco_intenso_v1"}   (aberto)
GET  /docs          Swagger, com o botão Authorize para o token        (aberto)
```

Toda resposta traz o cabeçalho `X-Tempo-Processamento-Ms`, o tempo gasto
dentro da API, sem a rede. Paridade, carga por tamanho de lote e latência em
produção: [docs/api_evidence.md](../docs/api_evidence.md).

## Lote: `POST /predict/lote`

É a rota que o passo `Inferir` do Dataflow chama (Frente A). Uma requisição
leva até 500 focos, e o modelo é chamado **uma vez** para o lote inteiro (uma
matriz, não um laço): no teste local, 500 focos levam uns 20 ms dentro da API.

| Regra | Comportamento |
|---|---|
| Cada item | A entrada de `/predict` mais o `id` do foco. Campos a mais são ignorados: a linha da Silver vai como está, inclusive com o horário no formato `"2026-10-14 18:42:00.000000 UTC"` |
| Resposta | Um item por foco enviado, **na mesma ordem**, com `id`, `status`, `probabilidade_intenso`, `intenso` e `erro` (nulo quando `ok`) |
| `status` | `ok`; `satelite_desconhecido` (fora de `satelites`); `entrada_invalida` (sem `id`, coordenada fora do Brasil, `risco_fogo` fora de 0 a 1, bioma desconhecido, campo obrigatório faltando). Fora de `ok`, a previsão vem nula e `erro` diz o motivo |
| Um item ruim | Não derruba o lote: vira status no próprio item |
| 422 no lote inteiro | Só com corpo malformado: sem `focos`, não é lista, lista vazia, mais de 500 itens ou item que não é objeto |
| 401 | Sem token ou com token errado, antes de olhar o corpo |

O tamanho que o Dataflow usa (`API_TAMANHO_LOTE` em `config.env`) sai do
teste de carga (`teste_carga.py`).

Para a Frente A desenvolver sem nuvem, a API roda local sem token (dublê):
`cd api && python modelo_provisorio/treinar.py && uvicorn app.main:app --port 8080`.
Use `http://127.0.0.1:8080` (no Windows, `localhost` tenta IPv6 antes e
atrasa cada chamada em 2 s).

## Logs estruturados

Cada requisição gera uma linha JSON (`app/registro.py`), que o Cloud Run guarda
em `jsonPayload`: `rota`, `metodo`, `status` e `tempo_ms`; no lote, também
`tamanho_lote`, `itens_ok`, `itens_satelite_desconhecido`,
`itens_entrada_invalida` e `versao_modelo`. Para ver os últimos lotes:

```bash
gcloud logging read 'resource.labels.service_name="api-foco-intenso" AND jsonPayload.rota="/predict/lote"' \
  --limit=5 --format="table(timestamp, jsonPayload.tamanho_lote, jsonPayload.tempo_ms, jsonPayload.itens_ok)"
```

`latencia_producao.py` resume esses logs (tamanho médio de lote, p50 e p95)
durante um replay de verdade, para o slide de desempenho.

## Subir tudo com um comando

No Cloud Shell, no projeto `inpe-fire-hotspots`:

```bash
git clone https://github.com/vitor-rodovalho/inpe-fire-hotspots.git && cd inpe-fire-hotspots && bash api/subir_api.sh
```

| Etapa | O que faz | Custo |
|---|---|---|
| 1 a 4 | Confere acesso e conta de serviço, liga as APIs, cria o repositório Docker | US$ 0 |
| 5 | Monta o pacote v1 (`montar_pacote_v1.py`): `EXPORT MODEL`, 50 focos de paridade com o `ML.PREDICT` e a conferência local. Pula se já estiver pronto | Centavos (lê alguns MB) |
| 6 | Build no Cloud Build, imagem no Artifact Registry, deploy no Cloud Run | US$ 0 (cota gratuita) |
| 7 | Testa a URL pública (`testar_api.py`) e grava `docs/api_evidence.md` | US$ 0 |

Para no primeiro erro dizendo o que fazer, e pode ser rodado de novo. Se
faltar uma permissão (acesso ao projeto, Cloud Build ou acesso público), a
mensagem traz o comando que o dono do projeto precisa rodar.

## Estrutura

```
app/
  main.py      Rotas e carregamento do modelo quando o contêiner sobe
  auth.py      Token fixo exigido em POST /predict e /predict/lote (401 sem ele)
  schemas.py   Contrato: campos, tipos e faixas válidas (fora delas, 422 ou entrada_invalida no lote)
  registro.py  Logs em JSON, uma linha por requisição
  features.py  Entrada -> variáveis do modelo, calculadas como na Gold
  modelo.py    Lê o pacote (pasta local ou gs://) e monta o vetor como o ML.PREDICT
  config.py    Variáveis de ambiente
modelo_provisorio/
  treinar.py   Modelo de teste no formato do export, com dados sintéticos
tests/         pytest, sem nuvem
montar_pacote_v1.py   C5: export do modelo real, paridade e publicação do pacote
testar_api.py         Testa a API no ar: token (401), paridade (avulso e em lote), erros 422 e latência
teste_carga.py        Latência de /predict/lote com lotes de 50, 200 e 500 (p50 e p95)
latencia_producao.py  Resume os logs dos lotes que o Dataflow mandou (tamanho médio, p50 e p95)
cliente_api.py        Chamada HTTP, leitura do token e gravação das seções de docs/api_evidence.md
```

## Contrato

| Campo | Tipo | Regra |
|---|---|---|
| `satelite` | texto | Precisa estar na tabela `satelites` (senão 422) |
| `data_hora_gmt` | data e hora | ISO 8601 ou o formato do INPE (`2026-10-14 18:42:00`); sem fuso, é GMT |
| `lat`, `lon` | número | Dentro do retângulo do Brasil (o mesmo do pipeline) |
| `bioma` | texto, opcional | Um dos seis biomas do INPE; ausente ou vazio vira nulo |
| `numero_dias_sem_chuva` | número, opcional | `>= 0`; vazio ou `-999` vira nulo |
| `precipitacao` | número, opcional | `>= 0`; vazio ou `-999` vira nulo |
| `risco_fogo` | número, opcional | De 0 a 1; vazio ou `-999` vira nulo |

O FRP não entra: é o que o modelo estima. Campos a mais são ignorados, então
uma linha da Silver pode ser enviada como está. `intenso` é
`probabilidade_intenso >= 0,5`, o mesmo limiar do `ML.PREDICT`. Como o modelo
foi treinado com `auto_class_weights`, a probabilidade não é calibrada e esse
limiar marca mais intensos do que existem (ver `docs/model_metrics.md`).

## Autenticação

A URL é pública (vai para o professor), então `POST /predict` exige um token
fixo no cabeçalho `Authorization: Bearer <token>`. Sem ele, ou com um token
errado, a resposta é **401**, conferido antes do corpo: quem não tem o token
não recebe nem os erros de validação. `/health` e `/docs` continuam abertos.

| Onde | Como |
|---|---|
| Guardado | Segredo `api-foco-intenso-token` no **Secret Manager** (`SEGREDO_API_TOKEN`), criado por `infra/10_segredo_token.sh`, que reaproveita o token do Trabalho 2. Cópia pessoal em `config.local.env`, fora do GitHub |
| No Cloud Run | `--set-secrets=API_TOKEN=api-foco-intenso-token:latest` no `deploy.sh`, que recusa publicar sem o segredo. O token não passa por nenhum script nem aparece na configuração do serviço |
| Quem lê | As contas da API, do Dataflow, do Airflow e do painel, cada uma com `roles/secretmanager.secretAccessor` só nesse segredo (`infra/12_permissoes_final.sh`, rodado pelo dono do projeto) |
| Nos scripts | `testar_api.py`, `teste_carga.py`, `scripts/demo.py` e `medir_latencia.sh` leem sozinhos: `API_TOKEN`, `config.local.env` ou o segredo, pelo `gcloud` |
| No Swagger | Botão **Authorize** em `/docs`, colando só o token |
| No Postman | Aba Authorization, tipo **Bearer Token** |

Para ver o token do serviço no ar (precisa de acesso ao projeto):

```bash
cd api && python3 -c "from cliente_api import ler_token; print(ler_token())"
```

Na máquina, sem `API_TOKEN`, a checagem fica desligada e a API avisa no log.
É um token fixo, sem expiração. Para trocá-lo: `bash infra/10_segredo_token.sh
--novo` (cria uma versão nova do segredo) e `bash api/deploy.sh` (a revisão nova
lê a versão nova; até lá, vale o token antigo).

## Como o modelo responde igual ao BigQuery

O boosted tree exportado não recebe as variáveis como um XGBoost comum. O
`modelo.py` monta o vetor como o `ML.PREDICT` monta (descoberto na C3,
`model/README.md`):

| Variável | Vira |
|---|---|
| `lat`, `lon`, `hora`, `mes`, clima | O valor; **nulo vira a média do treino** (de `assets/model_metadata.json`) |
| `tipo_orbita`, `bioma` | **O índice no vocabulário** (`assets/<i>_categorical_label.txt`), não one-hot; nulo ou desconhecido vira 0 (`_null_filler`) |

A saída tem uma coluna por classe, na ordem `["true", "false"]`; a
probabilidade de intenso é a da classe `"true"`. `hora` e `mes` saem de
`data_hora_gmt` em GMT, como na Gold, e `tipo_orbita` vem de `satelites.json`.

**A prova:** `montar_pacote_v1.py` só publica o pacote se os 50 focos de
`model/paridade.jsonl` (40 completos, 5 com clima nulo e 5 sem bioma) derem,
passando pelo código da API, a mesma probabilidade do `ML.PREDICT` com
diferença de até 1e-6. Depois, `testar_api.py` repete a conferência contra a
URL pública, até a 4ª casa.

## Pacote do modelo

Fica em `gs://<BUCKET>/modelos/foco_intenso/v1/`: os arquivos do `EXPORT MODEL`
mais três gravados por `montar_pacote_v1.py`. A variável de ambiente
`MODELO_URI` diz onde ele está.

| Arquivo | De onde vem | Conteúdo |
|---|---|---|
| `manifest.json` | `montar_pacote_v1.py` | Versão, arquivo do Booster e limiar de decisão |
| `satelites.json` | `montar_pacote_v1.py`, de `focos.satelites` | Satélite para tipo de órbita |
| `model.json` | `montar_pacote_v1.py` | O Booster do export salvo no formato atual do XGBoost |
| `model.bst` | `EXPORT MODEL` | O Booster no formato do XGBoost 0.82 (reserva, caso o JSON não passe na paridade) |
| `assets/` | `EXPORT MODEL` | Ordem das variáveis, médias, classes e vocabulários |

A API baixa só esses arquivos; o servidor de exemplo que vem no export não é
usado.

## Rodar na máquina

```bash
cd api
python -m venv .venv && source .venv/bin/activate   # Windows: .venv\Scripts\activate
pip install -r requirements-dev.txt

python modelo_provisorio/treinar.py   # pacote de teste, no formato do export, em modelo_local/
python -m pytest                      # testes, sem nuvem
uvicorn app.main:app --reload         # http://localhost:8000/docs
```

Chamada de exemplo com o corpo pronto em `exemplos/foco.json` (o arquivo
evita problema de acento no terminal do Windows; também serve para o Postman):

```bash
curl -X POST localhost:8000/predict -H "Content-Type: application/json" --data-binary @exemplos/foco.json
```

Contra o Cloud Run, com o token:

```bash
curl -X POST https://api-foco-intenso-21360820866.us-central1.run.app/predict \
  -H "Content-Type: application/json" -H "Authorization: Bearer $API_TOKEN" --data-binary @exemplos/foco.json
```

## Docker

A imagem (`python:3.12-slim-bookworm`) leva só `requirements.txt` e `app/`,
roda sem root e escuta na porta da variável `PORT`. O modelo não vai na
imagem: a API baixa o pacote de `MODELO_URI` ao subir, então trocar de modelo
não exige reconstruir.

```bash
docker build -t api-foco-intenso api/
docker run --rm -p 8080:8080 -e MODELO_URI=/modelo \
  -v "$PWD/api/modelo_local:/modelo:ro" api-foco-intenso
```

## Scripts

| Script | O que faz |
|---|---|
| `subir_api.sh [--modelo V] [--min N]` | Tudo em sequência, com as checagens de acesso (padrão: `MODELO_VERSAO` de `config.env`, `v1`) |
| `montar_pacote_v1.py [--so-validar]` | C5: export, `satelites.json`, `manifest.json`, `model/paridade.jsonl`, conferência e publicação |
| `deploy.sh [--modelo V] [--min N]` | Cloud Build -> Artifact Registry (tag = commit) -> Cloud Run; chama `/health` e `/predict` no fim |
| `testar_api.py URL [--gravar]` | Paridade (avulso e em lote), erros 422 e latência na URL; com `--gravar`, escreve a seção "testes" de `docs/api_evidence.md` |
| `teste_carga.py [URL] [--paralelas N] [--gravar]` | Lotes de 50, 200 e 500: p50 e p95 no cliente e dentro da API, focos por segundo |
| `latencia_producao.py --desde T [--gravar]` | Lotes reais do Dataflow, lidos dos logs: tamanho médio, p50 e p95 |
| `instancias_minimas.sh 0\|1` | Liga ou desliga a instância sempre ativa, sem novo build (dia da apresentação) |
| `publicar_modelo.sh [--pasta P] [--versao V]` | Copia um pacote local para `modelos/foco_intenso/<V>/` (usado pelo modelo provisório) |
| `medir_latencia.sh [URL] [N]` | N chamadas a `/predict`: a primeira à parte (cold start), depois mediana e p95 |

Configuração do serviço (`config.env`): 1 CPU, `CLOUD_RUN_MEMORIA`, no
máximo `CLOUD_RUN_MAX_INSTANCIAS` instâncias, `CLOUD_RUN_CONCORRENCIA`
requisições por instância, acesso público (a URL vai para
o professor), `--cpu-boost` para encurtar o cold start e 0 instâncias mínimas.
A demo da apresentação fica em `scripts/demo.py`, e o roteiro do dia em
[docs/checklist_apresentacao.md](../docs/checklist_apresentacao.md).
