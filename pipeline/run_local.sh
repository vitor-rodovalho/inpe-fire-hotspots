#!/usr/bin/env bash
# Roda o pipeline na sua máquina. Dois modos:
#
#   bash pipeline/run_local.sh
#       Lê a assinatura real do Pub/Sub, chama a API real (token lido do
#       Secret Manager com a sua conta) e grava nas tabelas reais do BigQuery.
#       Custo quase zero, mas os focos do teste ficam nas tabelas. Ctrl+C encerra.
#
#   bash pipeline/run_local.sh --offline
#       Sem nuvem: sobe o dublê da API (pipeline/api_falsa.py) nesta máquina,
#       lê ARQUIVO_MENSAGENS_LOCAL (gravado por replay_pubsub --saida), grava
#       cada tabela num .jsonl em PASTA_SAIDA_LOCAL e termina sozinho, levando
#       o dublê junto. Usa as referências de exemplo (pipeline/references_example.json).
#       Para ver as novas tentativas e a falha_api, o dublê pode errar de propósito:
#         API_FALSA_TAXA_FALHA=0.5 bash pipeline/run_local.sh --offline
#
# Outras opções são repassadas ao main.py, com caminhos relativos à raiz do
# repositório, por exemplo:
#   bash pipeline/run_local.sh --offline --api-tamanho-lote 50
source "$(dirname "$0")/../infra/common.sh"
cd "${RAIZ_REPO}"

# Dublê da API (só no modo sem nuvem)
PORTA_API_FALSA=8765
TOKEN_API_FALSA=token-local               # Token falso: o dublê só aceita este
REFERENCIAS_LOCAIS=pipeline/references_example.json
ESPERA_DUBLE_S=10                         # Quanto esperar o dublê responder /health
API_FALSA_TAXA_FALHA="${API_FALSA_TAXA_FALHA:-0}"
API_FALSA_ATRASO_MS="${API_FALSA_ATRASO_MS:-0}"

subir_api_falsa() {
  python3 pipeline/api_falsa.py \
    --porta="${PORTA_API_FALSA}" \
    --token="${TOKEN_API_FALSA}" \
    --referencias="${REFERENCIAS_LOCAIS}" \
    --taxa-falha="${API_FALSA_TAXA_FALHA}" \
    --atraso-ms="${API_FALSA_ATRASO_MS}" &
  PID_API_FALSA=$!
  # O dublê trata o SIGTERM e mostra quantos lotes respondeu antes de sair
  trap 'kill "${PID_API_FALSA}" 2>/dev/null || true; wait "${PID_API_FALSA}" 2>/dev/null || true' EXIT

  local limite=$((SECONDS + ESPERA_DUBLE_S))
  until curl -sf "http://127.0.0.1:${PORTA_API_FALSA}/health" >/dev/null; do
    if (( SECONDS >= limite )) || ! kill -0 "${PID_API_FALSA}" 2>/dev/null; then
      echo "ERRO: o dublê da API não subiu na porta ${PORTA_API_FALSA} (ela já está em uso?)." >&2
      exit 1
    fi
    sleep 0.2
  done
}

if [[ "${1:-}" == "--offline" ]]; then
  shift
  subir_api_falsa
  # O token do dublê vai por variável de ambiente, e só neste modo o main.py a lê
  export API_TOKEN="${TOKEN_API_FALSA}"
  # FnApiRunner, e não DirectRunner: veja RUNNERS_LOCAIS em main.py
  ARGUMENTOS=(
    --runner=FnApiRunner
    --entrada="${ARQUIVO_MENSAGENS_LOCAL}"
    --saida-local="${PASTA_SAIDA_LOCAL}"
    --referencias="${REFERENCIAS_LOCAIS}"
    --api-url="http://127.0.0.1:${PORTA_API_FALSA}"
  )
else
  ARGUMENTOS=(
    --runner=DirectRunner
    --projeto="${PROJECT_ID}"
    --dataset="${DATASET}"
    --assinatura="${ASSINATURA}"
    --api-url="$(url_api)"
  )
fi

python3 pipeline/main.py "${ARGUMENTOS[@]}" "$@"
