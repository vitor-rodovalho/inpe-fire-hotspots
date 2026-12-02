#!/usr/bin/env bash
# Sobe o painel na máquina, lendo o BigQuery com a sua credencial
# (gcloud auth application-default login).
#
# Carrega config.env e config.local.env (infra/common.sh). Com DATASET_TESTE
# definido, lê o dataset de teste, como o sql/run_sql.sh. O simulador usa a URL
# fixa da API no Cloud Run e o token do config.local.env (API_TOKEN) ou, se você
# tiver acesso, do Secret Manager.
#
# Uso:
#   bash frontend/run_local.sh                              # dataset focos
#   DATASET_TESTE=focos_teste bash frontend/run_local.sh    # dados de teste (sql/teste/02)
#   PORTA=8502 bash frontend/run_local.sh
#
# Pré-requisito: o ambiente Python do painel (veja frontend/README.md).
source "$(dirname "$0")/../infra/common.sh"
cd "${RAIZ_REPO}/frontend"

export DATASET="${DATASET_TESTE:-${DATASET}}"
export API_URL="${API_URL:-$(url_api)}"
export API_TOKEN="${API_TOKEN:-$(ler_token_segredo || true)}"
PORTA="${PORTA:-8501}"

STREAMLIT=".venv/bin/streamlit"
if [[ ! -x "${STREAMLIT}" ]]; then
  STREAMLIT="$(command -v streamlit || true)"
fi
if [[ -z "${STREAMLIT}" ]]; then
  echo "ERRO: Streamlit não encontrado. Crie o ambiente: veja frontend/README.md." >&2
  exit 1
fi
if [[ -z "${API_TOKEN}" ]]; then
  log "Sem API_TOKEN (config.local.env ou Secret Manager): o simulador fica desligado."
fi

log "Painel em http://localhost:${PORTA} (dataset ${DATASET})"
exec "${STREAMLIT}" run app.py --server.port="${PORTA}"
