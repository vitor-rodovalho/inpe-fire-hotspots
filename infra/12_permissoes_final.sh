#!/usr/bin/env bash
# Permissões do Trabalho Final que só o dono do projeto pode dar.
#
# O papel de Editor cria recursos, mas não concede papéis (IAM). Por isso os
# outros scripts da Frente B (10_segredo_token.sh, 11_cloud_run_jobs.sh e
# api/deploy.sh) rodam com Editor, e tudo o que é IAM fica aqui, num só lugar:
#
#   - cria a conta SA_JOBS, usada pelos Cloud Run Jobs de ingestão;
#   - SA_JOBS: grava no bucket (download) e publica nos tópicos de produção e
#     de teste (replay);
#   - acesso de leitura ao token da API (segredo SEGREDO_API_TOKEN) para a API
#     (--set-secrets), o Dataflow, o Airflow, o painel e os e-mails de
#     EMAILS_EQUIPE (o papel de Editor não lê valores de segredos);
#   - SA_DATAFLOW: leitura das imagens do ARTIFACT_REPO, de onde o Flex Template
#     do streaming baixa a imagem do lançador e dos workers.
#
# As contas do Airflow (Frente C) e do painel (Frente D) são criadas pelos
# scripts daquelas frentes. Se ainda não existirem, são puladas com aviso; rode
# este script de novo quando elas forem criadas. Rodar de novo não duplica
# nada.
#
# Pré-requisitos: 04_bucket.sh, 07_pubsub.sh, 09_artifact_registry.sh e
# 10_segredo_token.sh.
#
# Uso (dono do projeto): bash infra/12_permissoes_final.sh
source "$(dirname "$0")/common.sh"

PAPEL_JOBS_BUCKET=roles/storage.objectAdmin       # download_inpe.py cria e substitui arquivos e o manifesto
PAPEL_JOBS_TOPICO=roles/pubsub.publisher          # replay_pubsub.py
PAPEL_LER_SEGREDO=roles/secretmanager.secretAccessor
PAPEL_DATAFLOW_IMAGENS=roles/artifactregistry.reader  # Flex Template (pipeline/template_build.sh)
CONTAS_QUE_LEEM_O_TOKEN=("${SA_API_EMAIL}" "${SA_DATAFLOW_EMAIL}" "${SA_AIRFLOW_EMAIL}" "${SA_PAINEL_EMAIL}")

conta_existe() { gcloud iam service-accounts describe "$1" >/dev/null 2>&1; }

if ! gcloud secrets describe "${SEGREDO_API_TOKEN}" >/dev/null 2>&1; then
  echo "ERRO: o segredo ${SEGREDO_API_TOKEN} ainda não existe. Rode antes: bash infra/10_segredo_token.sh" >&2
  exit 1
fi

if conta_existe "${SA_JOBS_EMAIL}"; then
  log "Conta de serviço ${SA_JOBS} já existe, seguindo."
else
  log "Criando conta de serviço ${SA_JOBS}"
  gcloud iam service-accounts create "${SA_JOBS}" --display-name="Cloud Run Jobs de ingestão (download e replay)"
fi

log "Papéis da conta dos Jobs"
gcloud storage buckets add-iam-policy-binding "gs://${BUCKET}" \
  --member="serviceAccount:${SA_JOBS_EMAIL}" --role="${PAPEL_JOBS_BUCKET}" >/dev/null
echo "  ${PAPEL_JOBS_BUCKET} em gs://${BUCKET} -> ${SA_JOBS_EMAIL}"
for topico in "${TOPICO}" "${TOPICO_TESTE}"; do
  gcloud pubsub topics add-iam-policy-binding "${topico}" \
    --member="serviceAccount:${SA_JOBS_EMAIL}" --role="${PAPEL_JOBS_TOPICO}" >/dev/null
  echo "  ${PAPEL_JOBS_TOPICO} em ${topico} -> ${SA_JOBS_EMAIL}"
done

log "Leitura do token da API (${SEGREDO_API_TOKEN})"
for conta in "${CONTAS_QUE_LEEM_O_TOKEN[@]}"; do
  if ! conta_existe "${conta}"; then
    echo "  [pulada] ${conta} ainda não existe. Rode este script de novo depois que ela for criada."
    continue
  fi
  gcloud secrets add-iam-policy-binding "${SEGREDO_API_TOKEN}" \
    --member="serviceAccount:${conta}" --role="${PAPEL_LER_SEGREDO}" >/dev/null
  echo "  ${PAPEL_LER_SEGREDO} -> ${conta}"
done

# O papel de Editor não lê valores de segredos. Sem isto, um colega não
# consegue rodar testar_api.py, teste_carga.py nem a demo sem copiar o token à mão
if [[ -n "${EMAILS_EQUIPE:-}" ]]; then
  for email in ${EMAILS_EQUIPE}; do
    gcloud secrets add-iam-policy-binding "${SEGREDO_API_TOKEN}" \
      --member="user:${email}" --role="${PAPEL_LER_SEGREDO}" >/dev/null
    echo "  ${PAPEL_LER_SEGREDO} -> ${email}"
  done
else
  echo "  EMAILS_EQUIPE vazio em config.local.env: nenhum colega recebeu leitura do token."
fi

log "Leitura das imagens do Flex Template (${ARTIFACT_REPO})"
gcloud artifacts repositories add-iam-policy-binding "${ARTIFACT_REPO}" \
  --location="${REGIAO}" \
  --member="serviceAccount:${SA_DATAFLOW_EMAIL}" --role="${PAPEL_DATAFLOW_IMAGENS}" >/dev/null
echo "  ${PAPEL_DATAFLOW_IMAGENS} em ${ARTIFACT_REPO} -> ${SA_DATAFLOW_EMAIL}"

log "Pronto. Agora quem tem Editor já pode rodar: bash api/deploy.sh e bash infra/11_cloud_run_jobs.sh"
