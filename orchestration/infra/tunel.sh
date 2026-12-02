#!/usr/bin/env bash
# Abre um túnel SSH até a VM do Airflow: http://localhost:8080 na sua máquina
# vira a interface do Airflow. A VM não abre porta nenhuma para a internet, e
# dentro dela a porta 8080 só escuta em 127.0.0.1.
#
# Deixe o terminal aberto enquanto usar a interface; Ctrl+C fecha o túnel.
#
# Uso: bash orchestration/infra/tunel.sh [porta local, padrão 8080]
source "$(dirname "$0")/../../infra/common.sh"

PORTA_LOCAL="${1:-8080}"
PORTA_AIRFLOW=8080

log "Túnel aberto: http://localhost:${PORTA_LOCAL}  (Ctrl+C para fechar)"
gcloud compute ssh "${VM_AIRFLOW}" --zone="${VM_AIRFLOW_ZONA}" -- \
  -N -L "${PORTA_LOCAL}:localhost:${PORTA_AIRFLOW}"
