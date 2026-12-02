#!/usr/bin/env bash
# Publica o Flex Template do pipeline de streaming:
#   1. constrói a imagem (pipeline/Dockerfile) com o Docker da máquina e a
#      envia ao ARTIFACT_REPO, com o commit como tag;
#   2. grava em DATAFLOW_TEMPLATE o arquivo do template, que aponta para essa
#      imagem e traz os parâmetros de pipeline/metadata.json.
#
# Depois disso, quem inicia o job (template_run.sh, ou o Airflow) só precisa do
# caminho do template e dos parâmetros. Rode de novo sempre que o código de
# pipeline/ mudar: o arquivo do template passa a apontar para a imagem nova.
#
# Por que não o Cloud Build: o construtor padrão dele usa um Docker antigo,
# que não abre as camadas comprimidas com zstd da imagem do Beam 2.77.0 e para
# com "archive/tar: invalid tar header". O Docker do Cloud Shell abre.
#
# Custo: só o armazenamento da imagem (~1 GB) no Artifact Registry.
# Precisa de Docker na máquina; o Cloud Shell já tem.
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

if ! command -v docker >/dev/null 2>&1; then
  echo "ERRO: este script precisa do Docker. Rode no Cloud Shell." >&2
  exit 1
fi

# O disco do Cloud Shell é pequeno: limpa o cache de builds anteriores antes
# e apaga a cópia local da imagem depois do envio (ela fica no Artifact Registry)
docker builder prune --all --force >/dev/null

log "Construindo ${IMAGEM} com o Docker local"
gcloud auth configure-docker "${REGIAO}-docker.pkg.dev" --quiet
docker build --platform=linux/amd64 --tag="${IMAGEM}" .

log "Enviando a imagem ao Artifact Registry"
docker push "${IMAGEM}"
docker image rm "${IMAGEM}" >/dev/null
docker builder prune --all --force >/dev/null

log "Gravando o template em ${DATAFLOW_TEMPLATE}"
gcloud dataflow flex-template build "${DATAFLOW_TEMPLATE}" \
  --image="${IMAGEM}" \
  --sdk-language=PYTHON \
  --metadata-file=metadata.json

log "Pronto. Para iniciar o job: bash pipeline/template_run.sh"
