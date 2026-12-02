#!/usr/bin/env bash
# Publica o painel (Streamlit) no Cloud Run como CLOUD_RUN_PAINEL, com a conta
# de serviço SA_PAINEL. No fim, confere se a página responde.
#
# Etapas (rodar de novo não duplica nada):
#   1. cria a conta SA_PAINEL, se ainda não existir (o papel de Editor basta);
#   2. dá à conta a leitura do BigQuery: roles/bigquery.jobUser (rodar
#      consultas) e roles/bigquery.dataViewer (ler as views e as tabelas por
#      trás delas). Conceder papel exige ser dono do projeto: com Editor, o
#      script mostra o comando que o dono precisa rodar e para;
#   3. constrói a imagem no Cloud Build e publica no Cloud Run.
#
# O token da API não passa por aqui: o Cloud Run lê o segredo
# SEGREDO_API_TOKEN quando a instância sobe (--set-secrets). A leitura do
# segredo pela conta do painel é dada pelo infra/12_permissoes_final.sh (dono
# do projeto), que precisa rodar depois que a conta existir.
#
# Custo: o Cloud Run cobra pelo tempo com alguém conectado. Com 0 instâncias
# mínimas, nada fica ligado parado. Cada página consulta views do BigQuery com
# cache (frontend/painel/config.py) e teto de 1 GB por consulta.
#
# O painel é público (--allow-unauthenticated), para abrir na apresentação sem
# login: ele só lê views agregadas e de focos públicos do INPE. O simulador
# chama a API com o token, do lado do servidor; o teto de instâncias limita o
# uso indevido.
#
# Uso:
#   bash frontend/deploy.sh                          # lê o dataset de produção
#   bash frontend/deploy.sh --dataset focos_teste    # lê os dados de teste
#   bash frontend/deploy.sh --min 1                  # dia da apresentação, sem cold start
source "$(dirname "$0")/../infra/common.sh"
cd "${RAIZ_REPO}/frontend"

# =============================================================================
# Constantes
# =============================================================================
PAINEL_MEMORIA=1Gi
PAINEL_MAX_INSTANCIAS=1          # Uma instância atende a apresentação inteira
PAINEL_TIMEOUT_S=3600            # O Streamlit mantém um WebSocket aberto por aba
PAPEIS_PROJETO=(roles/bigquery.jobUser roles/bigquery.dataViewer)
# =============================================================================

DATASET_PAINEL="${DATASET}"
MIN_INSTANCIAS=0
while [[ $# -gt 0 ]]; do
  case "$1" in
    --dataset) DATASET_PAINEL="$2"; shift 2 ;;
    --min) MIN_INSTANCIAS="$2"; shift 2 ;;
    *) echo "Opção desconhecida: $1" >&2; exit 1 ;;
  esac
done

TAG="$(git rev-parse --short HEAD)$(git diff --quiet HEAD -- . || echo '-alterado')"
IMAGEM="${REGIAO}-docker.pkg.dev/${PROJECT_ID}/${ARTIFACT_REPO}/${CLOUD_RUN_PAINEL}:${TAG}"

# 1. Conta de serviço
if gcloud iam service-accounts describe "${SA_PAINEL_EMAIL}" >/dev/null 2>&1; then
  log "Conta de serviço ${SA_PAINEL} já existe, seguindo."
else
  log "Criando conta de serviço ${SA_PAINEL}"
  gcloud iam service-accounts create "${SA_PAINEL}" --display-name="Painel Streamlit (só leitura do BigQuery)"
fi

# 2. Papéis no projeto
papeis_atuais=$(gcloud projects get-iam-policy "${PROJECT_ID}" \
  --flatten="bindings[].members" \
  --filter="bindings.members:serviceAccount:${SA_PAINEL_EMAIL}" \
  --format="value(bindings.role)")
for papel in "${PAPEIS_PROJETO[@]}"; do
  if grep -qx "${papel}" <<<"${papeis_atuais}"; then
    echo "  ${papel} já concedido a ${SA_PAINEL}"
    continue
  fi
  if ! gcloud projects add-iam-policy-binding "${PROJECT_ID}" \
    --member="serviceAccount:${SA_PAINEL_EMAIL}" --role="${papel}" --condition=None >/dev/null 2>&1; then
    echo >&2
    echo "ERRO: sem permissão para conceder ${papel}. O dono do projeto roda:" >&2
    for p in "${PAPEIS_PROJETO[@]}"; do
      echo "  gcloud projects add-iam-policy-binding ${PROJECT_ID} \\" >&2
      echo "    --member=serviceAccount:${SA_PAINEL_EMAIL} --role=${p} --condition=None" >&2
    done
    echo "  bash infra/12_permissoes_final.sh     # leitura do token da API pelo painel" >&2
    echo "e depois você roda este script de novo." >&2
    exit 1
  fi
  echo "  ${papel} -> ${SA_PAINEL_EMAIL}"
done

if ! gcloud secrets get-iam-policy "${SEGREDO_API_TOKEN}" \
  --flatten="bindings[].members" --format="value(bindings.members)" 2>/dev/null \
  | grep -qx "serviceAccount:${SA_PAINEL_EMAIL}"; then
  echo "ERRO: a conta ${SA_PAINEL} não lê o segredo ${SEGREDO_API_TOKEN}." >&2
  echo "O dono do projeto roda: bash infra/12_permissoes_final.sh" >&2
  exit 1
fi

# 3. Imagem e serviço
log "Construindo ${IMAGEM}"
gcloud builds submit . --tag="${IMAGEM}"

URL_API=$(url_api)
log "Publicando ${CLOUD_RUN_PAINEL} em ${REGIAO} (dataset ${DATASET_PAINEL}, mínimo ${MIN_INSTANCIAS} instância)"
gcloud run deploy "${CLOUD_RUN_PAINEL}" \
  --image="${IMAGEM}" \
  --region="${REGIAO}" \
  --service-account="${SA_PAINEL_EMAIL}" \
  --allow-unauthenticated \
  --set-env-vars="PROJECT_ID=${PROJECT_ID},REGIAO=${REGIAO},DATASET=${DATASET_PAINEL},DATA_CORTE=${DATA_CORTE},API_URL=${URL_API},API_TIMEOUT_S=${API_TIMEOUT_S},API_TENTATIVAS=${API_TENTATIVAS}" \
  --set-secrets="API_TOKEN=${SEGREDO_API_TOKEN}:latest" \
  --memory="${PAINEL_MEMORIA}" \
  --cpu=1 \
  --min-instances="${MIN_INSTANCIAS}" \
  --max-instances="${PAINEL_MAX_INSTANCIAS}" \
  --timeout="${PAINEL_TIMEOUT_S}" \
  --session-affinity \
  --labels="frente=d,dataset=${DATASET_PAINEL//[^a-z0-9_-]/_}"

NUMERO=$(gcloud projects describe "${PROJECT_ID}" --format="value(projectNumber)")
URL="https://${CLOUD_RUN_PAINEL}-${NUMERO}.${REGIAO}.run.app"
log "Conferindo ${URL}"
codigo=$(curl -s -o /dev/null -w "%{http_code}" "${URL}/_stcore/health")
if [[ "${codigo}" == "403" ]]; then
  echo "ERRO: o painel está no ar, mas não é público (403). O dono do projeto roda:" >&2
  echo "  gcloud run services add-iam-policy-binding ${CLOUD_RUN_PAINEL} --region=${REGIAO} \\" >&2
  echo "    --member=allUsers --role=roles/run.invoker" >&2
  exit 1
fi
if [[ "${codigo}" != "200" ]]; then
  echo "ERRO: ${URL}/_stcore/health respondeu ${codigo}. Veja os logs:" >&2
  echo "  gcloud run services logs read ${CLOUD_RUN_PAINEL} --region=${REGIAO} --limit=50" >&2
  exit 1
fi
log "Pronto: ${URL}"
