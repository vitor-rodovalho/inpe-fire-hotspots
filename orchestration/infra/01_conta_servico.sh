#!/usr/bin/env bash
# Cria a conta de serviço da VM do Airflow (SA_AIRFLOW) e dá a ela só os
# papéis de que as DAGs precisam. Precisa do DONO do projeto: o papel de
# Editor cria recursos, mas não concede papéis (IAM).
#
# Papéis no projeto:
#   run.viewer           estado das execuções dos Jobs e do serviço (focos_saude)
#   dataflow.developer   subir (Flex Template ou deploy.sh), consultar e drenar o job
#   bigquery.jobUser     rodar consultas
#   bigquery.dataEditor  gravar ops_saude, ops_replays, inferencias_reprocessadas
#   pubsub.viewer        ler a assinatura (focos_saude)
#   monitoring.viewer    tamanho e idade da fila (métricas do Pub/Sub)
#   logging.logWriter    logs da VM
#   browser              gcloud projects describe (url_api do infra/common.sh)
#
# Papéis em recursos específicos (o mínimo, em vez do projeto inteiro):
#   run.jobsExecutorWithOverrides  nos dois Cloud Run Jobs (argumentos por execução)
#   run.developer                  só no serviço da API (instâncias mínimas)
#   artifactregistry.reader        no ARTIFACT_REPO: mudar as instâncias mínimas
#                                  cria uma revisão nova da API, e o Cloud Run
#                                  confere se quem pede consegue ler a imagem dela
#   iam.serviceAccountUser         nas contas da API, do Dataflow e dos Jobs
#                                  (subir algo que roda como outra conta)
#   storage.objectAdmin            no bucket: sensor dos arquivos, tabelas
#                                  externas da Bronze e staging do deploy.sh
#   secretmanager.secretAccessor   nos segredos do alerta e no token da API
#                                  (o infra/12_permissoes_final.sh também dá o do token)
#
# Recurso que ainda não existe (Job, segredo) é pulado com aviso: rode de novo
# depois que ele for criado. Rodar de novo não duplica nada.
#
# Uso (dono do projeto): bash orchestration/infra/01_conta_servico.sh
source "$(dirname "$0")/../../infra/common.sh"

PAPEIS_PROJETO=(
  roles/run.viewer
  roles/dataflow.developer
  roles/bigquery.jobUser
  roles/bigquery.dataEditor
  roles/pubsub.viewer
  roles/monitoring.viewer
  roles/logging.logWriter
  roles/browser
)
PAPEL_EXECUTAR_JOB=roles/run.jobsExecutorWithOverrides
PAPEL_SERVICO_API=roles/run.developer
PAPEL_LER_IMAGENS=roles/artifactregistry.reader
PAPEL_USAR_CONTA=roles/iam.serviceAccountUser
PAPEL_BUCKET=roles/storage.objectAdmin
PAPEL_LER_SEGREDO=roles/secretmanager.secretAccessor

CONTAS_USADAS=("${SA_API_EMAIL}" "${SA_DATAFLOW_EMAIL}" "${SA_JOBS_EMAIL}")
JOBS=("${JOB_DOWNLOAD}" "${JOB_REPLAY}")
SEGREDOS=("${SEGREDO_ALERTA_SMTP}" "${SEGREDO_ALERTA_DESTINATARIOS}" "${SEGREDO_API_TOKEN}")
MEMBRO="serviceAccount:${SA_AIRFLOW_EMAIL}"

conta_existe() { gcloud iam service-accounts describe "$1" >/dev/null 2>&1; }

if conta_existe "${SA_AIRFLOW_EMAIL}"; then
  log "Conta de serviço ${SA_AIRFLOW} já existe, seguindo."
else
  log "Criando conta de serviço ${SA_AIRFLOW}"
  gcloud iam service-accounts create "${SA_AIRFLOW}" --display-name="VM do Airflow (orquestração dos focos)"
fi

log "Papéis no projeto"
for papel in "${PAPEIS_PROJETO[@]}"; do
  gcloud projects add-iam-policy-binding "${PROJECT_ID}" \
    --member="${MEMBRO}" --role="${papel}" --condition=None --quiet >/dev/null
  echo "  ${papel}"
done

log "Execução dos Cloud Run Jobs"
for job in "${JOBS[@]}"; do
  if ! gcloud run jobs describe "${job}" --region="${REGIAO}" >/dev/null 2>&1; then
    echo "  [pulado] ${job} ainda não existe (bash infra/11_cloud_run_jobs.sh). Rode este script de novo depois."
    continue
  fi
  gcloud run jobs add-iam-policy-binding "${job}" --region="${REGIAO}" \
    --member="${MEMBRO}" --role="${PAPEL_EXECUTAR_JOB}" --quiet >/dev/null
  echo "  ${PAPEL_EXECUTAR_JOB} em ${job}"
done

log "Instâncias mínimas da API"
if gcloud run services describe "${CLOUD_RUN_SERVICO}" --region="${REGIAO}" >/dev/null 2>&1; then
  gcloud run services add-iam-policy-binding "${CLOUD_RUN_SERVICO}" --region="${REGIAO}" \
    --member="${MEMBRO}" --role="${PAPEL_SERVICO_API}" --quiet >/dev/null
  echo "  ${PAPEL_SERVICO_API} em ${CLOUD_RUN_SERVICO}"
else
  echo "  [pulado] o serviço ${CLOUD_RUN_SERVICO} não existe."
fi

log "Leitura das imagens (${ARTIFACT_REPO})"
gcloud artifacts repositories add-iam-policy-binding "${ARTIFACT_REPO}" --location="${REGIAO}" \
  --member="${MEMBRO}" --role="${PAPEL_LER_IMAGENS}" >/dev/null
echo "  ${PAPEL_LER_IMAGENS} em ${ARTIFACT_REPO}"

log "Uso das contas da API, do Dataflow e dos Jobs"
for conta in "${CONTAS_USADAS[@]}"; do
  if ! conta_existe "${conta}"; then
    echo "  [pulada] ${conta} ainda não existe."
    continue
  fi
  gcloud iam service-accounts add-iam-policy-binding "${conta}" \
    --member="${MEMBRO}" --role="${PAPEL_USAR_CONTA}" --quiet >/dev/null
  echo "  ${PAPEL_USAR_CONTA} em ${conta}"
done

log "Bucket"
gcloud storage buckets add-iam-policy-binding "gs://${BUCKET}" \
  --member="${MEMBRO}" --role="${PAPEL_BUCKET}" >/dev/null
echo "  ${PAPEL_BUCKET} em gs://${BUCKET}"

log "Leitura dos segredos"
for segredo in "${SEGREDOS[@]}"; do
  if ! gcloud secrets describe "${segredo}" >/dev/null 2>&1; then
    echo "  [pulado] ${segredo} ainda não existe (alerta: bash orchestration/infra/02_segredos_alerta.sh)."
    continue
  fi
  gcloud secrets add-iam-policy-binding "${segredo}" \
    --member="${MEMBRO}" --role="${PAPEL_LER_SEGREDO}" >/dev/null
  echo "  ${PAPEL_LER_SEGREDO} em ${segredo}"
done

log "Pronto. Agora quem tem Editor já pode rodar: bash orchestration/infra/03_criar_vm.sh"
