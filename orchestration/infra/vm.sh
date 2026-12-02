#!/usr/bin/env bash
# Liga, para, mostra ou atualiza a VM do Airflow.
#
#   ligar      liga a VM; os contêineres sobem sozinhos (restart: always)
#   parar      para a VM (deixa de cobrar a máquina; o disco continua, uns centavos por dia)
#   status     estado da VM e dos contêineres
#   atualizar  git pull do branch atual na VM e reinício dos contêineres
#              (reconstrói a imagem se o Dockerfile ou os requirements mudaram)
#
# Lembrete: com a VM parada, nenhuma DAG roda, nem a ingestão diária.
#
# Uso: bash orchestration/infra/vm.sh ligar|parar|status|atualizar
source "$(dirname "$0")/../../infra/common.sh"

PASTA_REPO=/opt/focos/inpe-fire-hotspots
ACAO="${1:-status}"

na_vm() { gcloud compute ssh "${VM_AIRFLOW}" --zone="${VM_AIRFLOW_ZONA}" --command="$1"; }

case "${ACAO}" in
  ligar)
    gcloud compute instances start "${VM_AIRFLOW}" --zone="${VM_AIRFLOW_ZONA}"
    log "VM ligada. Os contêineres levam uns 2 minutos para ficar prontos."
    ;;
  parar)
    gcloud compute instances stop "${VM_AIRFLOW}" --zone="${VM_AIRFLOW_ZONA}"
    log "VM parada. As DAGs não rodam até ligar de novo."
    ;;
  status)
    gcloud compute instances describe "${VM_AIRFLOW}" --zone="${VM_AIRFLOW_ZONA}" --format="value(status)"
    na_vm "cd ${PASTA_REPO}/orchestration && sudo docker compose ps --format 'table {{.Service}}\t{{.Status}}'" || true
    ;;
  atualizar)
    na_vm "cd ${PASTA_REPO} && git pull --ff-only && cd orchestration && sudo docker compose up -d --build"
    log "Código atualizado e contêineres reiniciados."
    ;;
  *)
    echo "Uso: bash orchestration/infra/vm.sh ligar|parar|status|atualizar" >&2
    exit 1
    ;;
esac
