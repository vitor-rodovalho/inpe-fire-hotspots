#!/usr/bin/env bash
# Constrói a imagem de ingestion/ e cria (ou atualiza) os dois Cloud Run Jobs
# que geram os dados. O Airflow dispara os dois, mandando os argumentos em cada
# execução.
#
#   JOB_DOWNLOAD (job-download-inpe)  python3 download_inpe.py
#     Baixa do INPE para o bucket. Idempotente (não baixa de novo o que já
#     está lá), por isso tem novas tentativas automáticas.
#     Argumentos padrão: --tipo diario (todos os diários desde DIA_INICIO).
#
#   JOB_REPLAY (job-replay-focos)  python3 replay_pubsub.py
#     Publica os focos de um dia no Pub/Sub. SEM novas tentativas: repetir uma
#     publicação que caiu no meio duplicaria focos. Sem argumentos padrão: o
#     Job executado sem --inicio falha de propósito, em vez de publicar algo.
#
# As constantes vão como variáveis de ambiente, lidas do config.env, que segue
# como a fonte única dos nomes. A conta de serviço SA_JOBS e os papéis dela
# vêm de infra/12_permissoes_final.sh (dono do projeto).
#
# Executar à mão (os argumentos substituem os padrões):
#   gcloud run jobs execute job-download-inpe --region=us-central1 --wait \
#     --args=--tipo,diario,--inicio,2026-11-25
#   gcloud run jobs execute job-replay-focos --region=us-central1 --wait \
#     --args=--inicio,2026-11-25,--max-mensagens,50,--intervalo-fixo,0.01,--topico,focos-replay-teste
#
# Rodar de novo reconstrói a imagem e atualiza os dois Jobs; nada é duplicado.
#
# Uso: bash infra/11_cloud_run_jobs.sh
source "$(dirname "$0")/common.sh"
cd "${RAIZ_REPO}/ingestion"

# A tag é o commit, para saber exatamente qual código o Job roda
TAG="$(git rev-parse --short HEAD)$(git diff --quiet HEAD -- . || echo '-alterado')"
IMAGEM="${REGIAO}-docker.pkg.dev/${PROJECT_ID}/${ARTIFACT_REPO}/${JOBS_IMAGEM}:${TAG}"

# Constantes que os scripts de ingestão leem do ambiente (ingestion/common.py e download_inpe.py)
VARIAVEIS="PROJECT_ID=${PROJECT_ID},BUCKET=${BUCKET},TOPICO=${TOPICO}"
VARIAVEIS+=",PASTA_RAW_MENSAL=${PASTA_RAW_MENSAL},PASTA_RAW_DIARIO=${PASTA_RAW_DIARIO},PASTA_MANIFESTO=${PASTA_MANIFESTO}"
VARIAVEIS+=",INPE_URL_BASE=${INPE_URL_BASE},INPE_PASTA_MENSAL=${INPE_PASTA_MENSAL},INPE_PASTA_DIARIO=${INPE_PASTA_DIARIO}"
VARIAVEIS+=",MES_INICIO=${MES_INICIO},MES_FIM=${MES_FIM},DIA_INICIO=${DIA_INICIO}"

if ! gcloud iam service-accounts describe "${SA_JOBS_EMAIL}" >/dev/null 2>&1; then
  echo "ERRO: a conta ${SA_JOBS_EMAIL} não existe." >&2
  echo "O dono do projeto roda antes: bash infra/12_permissoes_final.sh" >&2
  exit 1
fi

log "Construindo ${IMAGEM}"
gcloud builds submit . --tag="${IMAGEM}"

log "Job ${JOB_DOWNLOAD}"
gcloud run jobs deploy "${JOB_DOWNLOAD}" \
  --image="${IMAGEM}" \
  --region="${REGIAO}" \
  --service-account="${SA_JOBS_EMAIL}" \
  --command=python3,download_inpe.py \
  --args=--tipo,diario \
  --set-env-vars="${VARIAVEIS}" \
  --tasks=1 \
  --max-retries=2 \
  --task-timeout="${JOB_DOWNLOAD_TIMEOUT}" \
  --memory="${JOB_DOWNLOAD_MEMORIA}" \
  --cpu=1 \
  --labels=frente=b \
  --quiet

log "Job ${JOB_REPLAY}"
# --args="": limpa argumentos que uma versão anterior tenha deixado
gcloud run jobs deploy "${JOB_REPLAY}" \
  --image="${IMAGEM}" \
  --region="${REGIAO}" \
  --service-account="${SA_JOBS_EMAIL}" \
  --command=python3,replay_pubsub.py \
  --args="" \
  --set-env-vars="${VARIAVEIS}" \
  --tasks=1 \
  --max-retries=0 \
  --task-timeout="${JOB_REPLAY_TIMEOUT}" \
  --memory="${JOB_REPLAY_MEMORIA}" \
  --cpu=1 \
  --labels=frente=b \
  --quiet

log "Pronto: $(gcloud run jobs list --region="${REGIAO}" --format='value(name)' | tr '\n' ' ')"
echo "  Teste seguro (não publica): gcloud run jobs execute ${JOB_REPLAY} --region=${REGIAO} --wait \\"
echo "    --args=--inicio,$(date -u -d yesterday +%F 2>/dev/null || echo AAAA-MM-DD),--somente-contar"
