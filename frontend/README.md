# Painel (Streamlit no Cloud Run)

Mostra ao vivo o resultado do fluxo enriquecido: os focos que o Dataflow gravou
na Silver com a previsão da API, os agregados por estado, o modelo em produção
e a saúde do ecossistema que o Airflow vigia.

O painel **só lê views** do BigQuery (as de `sql/gold/`), com filtro de
partição dentro delas, cache e teto de 1 GB por consulta. A única página que
chama a API é o simulador, com um foco hipotético.

| Página | Lê | Mostra |
|---|---|---|
| Mapa ao vivo | `vw_painel_focos_recentes` | Focos das últimas 1 a 24 h de chegada, coloridos pela probabilidade (cinza: sem previsão). Atualiza sozinho a cada 30 s |
| Por estado | `vw_previsoes_janela` | Focos, previstos intensos e intensos reais (só com FRP) por estado e por janela de 1 h da detecção |
| Modelo em produção | `vw_monitoramento`, `vw_desempenho_inferencia` | Acurácia, precisão e recall por hora contra o mês de teste; latência ponta a ponta, latência da API e taxa de falha por minuto |
| Saúde | `vw_saude_atual`, `vw_saude_historico` | Último status de cada verificação da DAG `focos_saude` e a linha do tempo de 24 h. Atualiza a cada minuto |
| Simulador | API `POST /predict` | Probabilidade de um foco montado no formulário |

## Estrutura

```
app.py                 Navegação entre as páginas
paginas/               Uma página por arquivo (scripts do Streamlit)
painel/config.py       Constantes e variáveis de ambiente (dataset, API, caches, limites)
painel/consultas.py    SQL das views (funções puras) e execução com cache
painel/agregados.py    Somas por estado e totais do monitoramento, refeitos pelas contagens
painel/simulador.py    Cliente do /predict: timeout, tentativas com espera exponencial, erros claros
painel/cores.py        Escala da probabilidade e cores de status
painel/formato.py      Números no formato brasileiro
painel/ui.py           Erros de consulta mostrados na tela sem derrubar a página
tests/                 pytest: SQL, contas, cliente da API e cada página com dados falsos
run_local.sh           Sobe o painel na máquina
deploy.sh              Conta de serviço, papéis, imagem e Cloud Run
```

## Rodar na máquina

```bash
uv venv --python 3.12 frontend/.venv          # ou python3.12 -m venv frontend/.venv
uv pip install --python frontend/.venv/bin/python -r frontend/requirements-dev.txt
gcloud auth application-default login         # o painel lê o BigQuery com a sua credencial

DATASET_TESTE=focos_teste bash frontend/run_local.sh   # dados de teste (sql/teste/02_dados_final.sql)
bash frontend/run_local.sh                              # dataset de produção
```

O simulador usa a URL fixa da API e o token do `config.local.env` (`API_TOKEN`)
ou do Secret Manager, se a sua conta puder ler o segredo.

Testes e lint (sem nuvem):

```bash
cd frontend && .venv/bin/ruff check . && .venv/bin/python -m pytest
```

## Publicar no Cloud Run

```bash
bash frontend/deploy.sh                         # lê o dataset focos
bash frontend/deploy.sh --dataset focos_teste   # lê os dados de teste
bash frontend/deploy.sh --min 1                 # dia da apresentação, sem cold start
```

O script cria a conta `sa-painel-focos` (se faltar), confere os papéis
`roles/bigquery.jobUser` e `roles/bigquery.dataViewer`, constrói a imagem no
Cloud Build e publica `app-focos-painel` com o token da API vindo do Secret
Manager (`--set-secrets`). Conceder papéis exige ser dono do projeto: com o
papel de Editor, o script mostra os comandos que o dono roda, incluindo o
`infra/12_permissoes_final.sh` (leitura do token pela conta do painel).

O painel é público (sem login), para abrir na apresentação: ele só mostra
dados públicos do INPE e agregados. Com 0 instâncias mínimas, nada fica
ligado parado; o teto é 1 instância.

## Custo das consultas

Com o volume do Trabalho 2 (1 milhão de focos de streaming, 196 MB), a view do
mapa lê cerca de 150 MB por consulta (135 MB medidos por dry-run nas colunas que
já existem, mais as da inferência), porque o filtro de partição só pode ser a
data de corte: o dia da detecção não diz quando o foco chegou. São uns
US$ 0,001 por consulta. Com o cache de 30 s, uma hora de painel aberto faz no
máximo 120 consultas do mapa (cerca de 18 GB, US$ 0,11), dentro do 1 TiB
gratuito do mês; por isso o painel não deve ficar aberto por dias. As outras
páginas guardam o resultado por 1 a 5 minutos.
