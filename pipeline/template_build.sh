#!/usr/bin/env bash
# Publica o Flex Template do pipeline de streaming:
#   1. constrói a imagem (pipeline/Dockerfile) no Cloud Build e guarda no
#      ARTIFACT_REPO, com o commit como tag;
#   2. grava em DATAFLOW_TEMPLATE o arquivo do template, que aponta para essa
#      imagem e traz os parâmetros de pipeline/metadata.json.
#
# Depois disso, quem inicia o job (template_run.sh, ou o Airflow) só precisa do
# caminho do template e dos parâmetros. Rode de novo sempre que o código de
# pipeline/ mudar: o arquivo do template passa a apontar para a imagem nova.
#
# Custo: alguns minutos de Cloud Build e uma imagem de ~2 GB no Artifact Registry.
# Não precisa de Docker na máquina.
#
# Pré-requisitos: infra/09_artifact_registry.sh e a leitura do repositório pela
# conta do Dataflow (roles/artifactregistry.reader em ARTIFACT_REPO).
#
# Uso: bash pipeline/template_build.sh
source "$(dirname "$0")/../infra/common.sh"
cd "${RAIZ_REPO}/pipeline"

# A tag é o commit, para saber exatamente qual código o template roda
TAG="$(git rev-parse --short HEAD)$(git diff --quiet HEAD -- . || echo '-alterado')"
IMAGEM="${REGIAO}-docker.pkg.dev/${PROJECT_ID}/${ARTIFACT_REPO}/${DATAFLOW_IMAGEM}:${TAG}"

log "Construindo ${IMAGEM} no Cloud Build"
gcloud builds submit . --tag="${IMAGEM}"

log "Gravando o template em ${DATAFLOW_TEMPLATE}"
gcloud dataflow flex-template build "${DATAFLOW_TEMPLATE}" \
  --image="${IMAGEM}" \
  --sdk-language=PYTHON \
  --metadata-file=metadata.json

log "Pronto. Para iniciar o job: bash pipeline/template_run.sh"
