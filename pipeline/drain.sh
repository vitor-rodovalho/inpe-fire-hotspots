#!/usr/bin/env bash
# Encerra o job do Dataflow sem perder dados: para de ler o Pub/Sub, termina o
# que já estava em andamento (inclusive as janelas abertas) e desliga os workers.
#
# Uso:
#   bash pipeline/drain.sh                    # Drain (recomendado)
#   bash pipeline/drain.sh --cancelar         # Para na hora, descartando o que estava em andamento
#   bash pipeline/drain.sh --teste            # O job de teste (template_run.sh --teste)
#   bash pipeline/drain.sh --teste --cancelar
source "$(dirname "$0")/../infra/common.sh"

NOME_JOB="${DATAFLOW_JOB}"
CANCELAR=0
for opcao in "$@"; do
  case "${opcao}" in
    --teste) NOME_JOB="${DATAFLOW_JOB}-teste" ;;
    --cancelar) CANCELAR=1 ;;
    *) echo "Opção desconhecida: ${opcao} (use --teste e/ou --cancelar)" >&2; exit 1 ;;
  esac
done

JOB_ATIVO=$(gcloud dataflow jobs list --region="${REGIAO}" --status=active \
  --filter="name=${NOME_JOB}" --format="value(id)")
if [[ -z "${JOB_ATIVO}" ]]; then
  log "Nenhum job ativo chamado ${NOME_JOB}."
  exit 0
fi

if [[ "${CANCELAR}" == "1" ]]; then
  log "Cancelando ${JOB_ATIVO}"
  gcloud dataflow jobs cancel "${JOB_ATIVO}" --region="${REGIAO}"
else
  log "Drenando ${JOB_ATIVO} (leva alguns minutos para os workers desligarem)"
  gcloud dataflow jobs drain "${JOB_ATIVO}" --region="${REGIAO}"
fi
