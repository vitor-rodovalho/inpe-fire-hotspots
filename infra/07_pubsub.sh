#!/usr/bin/env bash
# Cria o tópico do replay e a assinatura que o Dataflow consome.
# Uso: bash infra/07_pubsub.sh
source "$(dirname "$0")/common.sh"

if gcloud pubsub topics describe "${TOPICO}" >/dev/null 2>&1; then
  log "Tópico ${TOPICO} já existe, seguindo."
else
  log "Criando tópico ${TOPICO}"
  gcloud pubsub topics create "${TOPICO}"
fi

if gcloud pubsub subscriptions describe "${ASSINATURA}" >/dev/null 2>&1; then
  log "Assinatura ${ASSINATURA} já existe, seguindo."
else
  log "Criando assinatura ${ASSINATURA}"
  gcloud pubsub subscriptions create "${ASSINATURA}" \
    --topic="${TOPICO}" \
    --ack-deadline="${ACK_DEADLINE_S}" \
    --message-retention-duration="${RETENCAO_MENSAGENS}" \
    --expiration-period=never
fi

# Tópico de teste do replay (Trabalho Final): o job-replay-focos publica aqui
# com --topico, e nenhum Dataflow lê. Assim dá para testar o Job sem duplicar
# focos na Silver. A assinatura serve só para conferir as mensagens com pull.
if gcloud pubsub topics describe "${TOPICO_TESTE}" >/dev/null 2>&1; then
  log "Tópico de teste ${TOPICO_TESTE} já existe, seguindo."
else
  log "Criando tópico de teste ${TOPICO_TESTE}"
  gcloud pubsub topics create "${TOPICO_TESTE}"
fi

if gcloud pubsub subscriptions describe "${ASSINATURA_TESTE}" >/dev/null 2>&1; then
  log "Assinatura de teste ${ASSINATURA_TESTE} já existe, seguindo."
else
  log "Criando assinatura de teste ${ASSINATURA_TESTE}"
  gcloud pubsub subscriptions create "${ASSINATURA_TESTE}" \
    --topic="${TOPICO_TESTE}" \
    --ack-deadline="${ACK_DEADLINE_S}" \
    --message-retention-duration="${RETENCAO_MENSAGENS_TESTE}" \
    --expiration-period=never
fi

log "Pronto: ${TOPICO} -> ${ASSINATURA} e ${TOPICO_TESTE} -> ${ASSINATURA_TESTE}. Teste com: bash infra/08_test_pubsub.sh"
