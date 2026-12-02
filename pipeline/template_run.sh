#!/usr/bin/env bash
# Inicia o job de streaming pelo Flex Template (publicado por template_build.sh).
# É o mesmo pedido que a DAG que liga o ambiente faz; este script serve para
# rodar à mão e como referência dos parâmetros.
#
# Recusa iniciar se já houver um job ativo com o mesmo nome (rode drain.sh antes).
#
# Custo: o mesmo do deploy.sh, 1 worker n1-standard-2 com Streaming Engine,
# cerca de US$ 0,20 a 0,30 por hora ligado. Desligue com drain.sh.
#
# Uso:
#   bash pipeline/template_run.sh            # Produção: assinatura ASSINATURA, dataset DATASET
#   bash pipeline/template_run.sh --teste    # Teste: tópico de teste e dataset focos_teste
#
# No modo --teste, o job (DATAFLOW_JOB-teste) lê o tópico TOPICO_TESTE por uma
# assinatura só dele (ASSINATURA_TESTE_DATAFLOW, criada aqui se faltar) e grava
# em DATASET_TESTE_STREAMING. Assim a API real é chamada sem gastar nenhum dia do
# tópico de produção. A assinatura ASSINATURA_TESTE, usada para conferir o
# replay com pull, não é tocada: cada assinatura recebe a sua cópia das
# mensagens. O dataset de teste precisa das tabelas de sql/streaming/ e das de
# referência (veja pipeline/README.md).
source "$(dirname "$0")/../infra/common.sh"

DATASET_TESTE_STREAMING=focos_teste
ASSINATURA_TESTE_DATAFLOW=focos-replay-teste-dataflow

# Assinatura do job de teste no tópico de teste. Só recebe o que for publicado
# depois de ela existir, por isso é criada antes de o job subir
garantir_assinatura_teste() {
  if gcloud pubsub subscriptions describe "${ASSINATURA_TESTE_DATAFLOW}" >/dev/null 2>&1; then
    log "Assinatura ${ASSINATURA_TESTE_DATAFLOW} já existe, seguindo."
  else
    log "Criando a assinatura ${ASSINATURA_TESTE_DATAFLOW} no tópico ${TOPICO_TESTE}"
    gcloud pubsub subscriptions create "${ASSINATURA_TESTE_DATAFLOW}" \
      --topic="${TOPICO_TESTE}" \
      --ack-deadline="${ACK_DEADLINE_S}" \
      --message-retention-duration="${RETENCAO_MENSAGENS_TESTE}" \
      --expiration-period=never
  fi
}

NOME_JOB="${DATAFLOW_JOB}"
DATASET_JOB="${DATASET}"
ASSINATURA_JOB="${ASSINATURA}"
case "${1:-}" in
  "") ;;
  --teste)
    NOME_JOB="${DATAFLOW_JOB}-teste"
    DATASET_JOB="${DATASET_TESTE_STREAMING}"
    ASSINATURA_JOB="${ASSINATURA_TESTE_DATAFLOW}"
    ;;
  *) echo "Opção desconhecida: $1 (use --teste ou nada)" >&2; exit 1 ;;
esac

JOB_ATIVO=$(gcloud dataflow jobs list --region="${REGIAO}" --status=active \
  --filter="name=${NOME_JOB}" --format="value(id)")
if [[ -n "${JOB_ATIVO}" ]]; then
  echo "Já existe um job ativo chamado ${NOME_JOB} (${JOB_ATIVO})." >&2
  echo "Encerre com: bash pipeline/drain.sh ${1:-}" >&2
  exit 1
fi

if [[ "${NOME_JOB}" != "${DATAFLOW_JOB}" ]]; then
  garantir_assinatura_teste
fi

# Os parâmetros com os nomes de pipeline/metadata.json
PARAMETROS="projeto=${PROJECT_ID},dataset=${DATASET_JOB},assinatura=${ASSINATURA_JOB}"
PARAMETROS+=",api_url=$(url_api),api_segredo=${SEGREDO_API_TOKEN}"
PARAMETROS+=",api_tamanho_lote=${API_TAMANHO_LOTE},api_espera_lote_s=${API_ESPERA_LOTE_S}"
PARAMETROS+=",api_timeout_s=${API_TIMEOUT_S},api_tentativas=${API_TENTATIVAS}"

log "Iniciando ${NOME_JOB} pelo template ${DATAFLOW_TEMPLATE} (dataset ${DATASET_JOB}, assinatura ${ASSINATURA_JOB})"
gcloud dataflow flex-template run "${NOME_JOB}" \
  --template-file-gcs-location="${DATAFLOW_TEMPLATE}" \
  --region="${REGIAO}" \
  --service-account-email="${SA_DATAFLOW_EMAIL}" \
  --staging-location="gs://${BUCKET}/${PASTA_DATAFLOW_STAGING}" \
  --temp-location="gs://${BUCKET}/${PASTA_DATAFLOW_TMP}" \
  --worker-machine-type="${DATAFLOW_MAQUINA}" \
  --num-workers=1 \
  --max-workers="${DATAFLOW_MAX_WORKERS}" \
  --enable-streaming-engine \
  --additional-pipeline-options="disk_size_gb=${DATAFLOW_DISCO_GB}" \
  --parameters="${PARAMETROS}"

log "Job enviado. O lançador leva uns 3 a 5 minutos para subir os workers."
echo "  Acompanhe em https://console.cloud.google.com/dataflow/jobs?project=${PROJECT_ID}"
