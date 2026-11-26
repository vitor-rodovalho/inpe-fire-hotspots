#!/usr/bin/env bash
# Constrói a imagem da API no Cloud Build, guarda no Artifact Registry e
# publica o serviço no Cloud Run. No fim, chama /health e /predict na URL
# pública para confirmar que está respondendo.
#
# Custo: o Cloud Run cobra por requisição. Com --min 0 (padrão), nada fica
# ligado parado. No dia da apresentação, --min 1 evita o cold start; depois,
# volte para 0.
#
# Uso:
#   bash api/deploy.sh                    # modelo MODELO_VERSAO, 0 instâncias mínimas
#   bash api/deploy.sh --modelo v1        # outra versão do pacote no bucket
#   bash api/deploy.sh --min 1            # dia da apresentação
#
# Pré-requisitos: infra/00_setup_all.sh (APIs, bucket, conta da API e
# repositório Docker), o pacote do modelo no bucket e o token no Secret Manager
# (infra/10_segredo_token.sh), com acesso de leitura para a conta da API
# (infra/12_permissoes_final.sh, rodado pelo dono do projeto).
#
# O token não passa por aqui: o Cloud Run lê o segredo quando a instância sobe
# (--set-secrets). Depois de trocar o token (10_segredo_token.sh --novo), rode
# este script de novo para criar uma revisão que leia a versão nova.
source "$(dirname "$0")/../infra/common.sh"
cd "${RAIZ_REPO}/api"

VERSAO="${MODELO_VERSAO}"
MIN_INSTANCIAS=0
while [[ $# -gt 0 ]]; do
  case "$1" in
    --modelo) VERSAO="$2"; shift 2 ;;
    --min) MIN_INSTANCIAS="$2"; shift 2 ;;
    *) echo "Opção desconhecida: $1" >&2; exit 1 ;;
  esac
done

MODELO_URI="gs://${BUCKET}/${PASTA_MODELOS}/${VERSAO}"
# A tag é o commit, para saber exatamente qual código está no ar
TAG="$(git rev-parse --short HEAD)$(git diff --quiet HEAD -- . || echo '-alterado')"
IMAGEM="${REGIAO}-docker.pkg.dev/${PROJECT_ID}/${ARTIFACT_REPO}/${CLOUD_RUN_SERVICO}:${TAG}"

# Sem o segredo, a variável API_TOKEN ficaria vazia e POST /predict, aberto a qualquer um
if ! gcloud secrets versions describe latest --secret="${SEGREDO_API_TOKEN}" >/dev/null 2>&1; then
  echo "ERRO: o segredo ${SEGREDO_API_TOKEN} não existe ou não tem versão." >&2
  echo "Crie com: bash infra/10_segredo_token.sh" >&2
  exit 1
fi

if ! gcloud storage ls "${MODELO_URI}/manifest.json" >/dev/null 2>&1; then
  echo "ERRO: não há pacote do modelo em ${MODELO_URI}." >&2
  echo "Publique antes com: bash api/publicar_modelo.sh --versao ${VERSAO}" >&2
  exit 1
fi

log "Construindo ${IMAGEM}"
if ! gcloud builds submit . --tag="${IMAGEM}"; then
  NUMERO=$(gcloud projects describe "${PROJECT_ID}" --format="value(projectNumber)")
  echo >&2
  echo "ERRO no build. Se a mensagem fala em permissão (storage, artifactregistry), a conta" >&2
  echo "do Cloud Build não pode gravar a imagem. O dono do projeto roda:" >&2
  echo "  gcloud projects add-iam-policy-binding ${PROJECT_ID} \\" >&2
  echo "    --member=serviceAccount:${NUMERO}-compute@developer.gserviceaccount.com \\" >&2
  echo "    --role=roles/cloudbuild.builds.builder" >&2
  exit 1
fi

log "Publicando ${CLOUD_RUN_SERVICO} em ${REGIAO} (modelo ${VERSAO}, mínimo ${MIN_INSTANCIAS} instância)"
if ! gcloud run deploy "${CLOUD_RUN_SERVICO}" \
  --image="${IMAGEM}" \
  --region="${REGIAO}" \
  --service-account="${SA_API_EMAIL}" \
  --allow-unauthenticated \
  --set-env-vars="MODELO_URI=${MODELO_URI}" \
  --set-secrets="API_TOKEN=${SEGREDO_API_TOKEN}:latest" \
  --memory="${CLOUD_RUN_MEMORIA}" \
  --cpu=1 \
  --cpu-boost \
  --min-instances="${MIN_INSTANCIAS}" \
  --max-instances="${CLOUD_RUN_MAX_INSTANCIAS}" \
  --concurrency="${CLOUD_RUN_CONCORRENCIA}" \
  --timeout=30 \
  --labels="frente=b,modelo=${VERSAO//[^a-z0-9_-]/_}"; then
  echo >&2
  echo "ERRO no deploy. A revisão anterior continua no ar. Causas comuns:" >&2
  echo "  - 'Permission denied on secret': a conta ${SA_API_EMAIL} não lê o segredo." >&2
  echo "    O dono do projeto roda: bash infra/12_permissoes_final.sh" >&2
  echo "  - 'already been set with a different type': a revisão do Trabalho 2 tinha API_TOKEN" >&2
  echo "    como variável comum. Rode: gcloud run services update ${CLOUD_RUN_SERVICO} --region=${REGIAO} \\" >&2
  echo "      --remove-env-vars=API_TOKEN --set-secrets=API_TOKEN=${SEGREDO_API_TOKEN}:latest" >&2
  echo "    e depois este script de novo." >&2
  exit 1
fi

URL=$(url_api)

log "Conferindo ${URL}"
if [[ "$(curl -s -o /dev/null -w "%{http_code}" "${URL}/health")" == "403" ]]; then
  echo "ERRO: o serviço está no ar, mas não é público (403). O papel de editor não pode" >&2
  echo "liberar acesso público. O dono do projeto roda:" >&2
  echo "  gcloud run services add-iam-policy-binding ${CLOUD_RUN_SERVICO} --region=${REGIAO} \\" >&2
  echo "    --member=allUsers --role=roles/run.invoker" >&2
  exit 1
fi
curl -sS --fail "${URL}/health"
echo
# O papel de Editor não lê o valor do segredo: o token vem do config.local.env
# (gravado por infra/10_segredo_token.sh) ou, para quem tem acesso, do segredo
TOKEN="${API_TOKEN:-$(ler_token_segredo || true)}"
if [[ -z "${TOKEN}" ]]; then
  log "Sem o token na máquina (API_TOKEN no config.local.env), /predict não foi conferido."
  log "Pronto: ${URL}  (documentação em ${URL}/docs)"
  exit 0
fi
curl -sS --fail -X POST "${URL}/predict" \
  -H "Content-Type: application/json" \
  -H "Authorization: Bearer ${TOKEN}" \
  --data-binary @exemplos/foco.json \
  -w "\n(tempo total da chamada: %{time_total} s)\n"

log "Pronto: ${URL}  (documentação em ${URL}/docs)"
