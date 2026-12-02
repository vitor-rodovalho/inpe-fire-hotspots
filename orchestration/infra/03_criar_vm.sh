#!/usr/bin/env bash
# Cria a VM do Airflow (VM_AIRFLOW), que roda com a conta SA_AIRFLOW.
#
#  - e2-standard-2 (2 vCPU, 8 GB): o Airflow 3 com LocalExecutor pede uns 4 GB.
#    Custa uns US$ 1,60 por dia ligada; pare com: bash orchestration/infra/vm.sh parar
#  - Nenhuma porta aberta para a internet: a interface só é acessada por túnel
#    SSH (orchestration/infra/tunel.sh). O IP externo efêmero serve só para a
#    saída (pacotes, Gmail, API), sem precisar de Cloud NAT.
#  - --scopes=cloud-platform: quem limita o acesso são os papéis da conta
#    (orchestration/infra/01_conta_servico.sh), não os escopos.
#
# Depois de criar, instale o Airflow (roda dentro da VM):
#   gcloud compute ssh vm-airflow-focos --zone us-central1-a -- 'bash -s' < orchestration/infra/04_instalar_airflow.sh
#
# Rodar de novo com a VM já criada não muda nada.
#
# Uso: bash orchestration/infra/03_criar_vm.sh
source "$(dirname "$0")/../../infra/common.sh"

IMAGEM_FAMILIA=debian-12
IMAGEM_PROJETO=debian-cloud
DISCO_GB=30            # Imagem do Airflow com gcloud e Beam: uns 6 GB, mais logs

if ! gcloud iam service-accounts describe "${SA_AIRFLOW_EMAIL}" >/dev/null 2>&1; then
  echo "ERRO: a conta ${SA_AIRFLOW_EMAIL} não existe." >&2
  echo "O dono do projeto roda antes: bash orchestration/infra/01_conta_servico.sh" >&2
  exit 1
fi

if gcloud compute instances describe "${VM_AIRFLOW}" --zone="${VM_AIRFLOW_ZONA}" >/dev/null 2>&1; then
  log "A VM ${VM_AIRFLOW} já existe: $(gcloud compute instances describe "${VM_AIRFLOW}" \
    --zone="${VM_AIRFLOW_ZONA}" --format='value(status)')"
  echo "  Ligar: bash orchestration/infra/vm.sh ligar"
  exit 0
fi

log "Criando ${VM_AIRFLOW} (${VM_AIRFLOW_MAQUINA}) em ${VM_AIRFLOW_ZONA}"
gcloud compute instances create "${VM_AIRFLOW}" \
  --zone="${VM_AIRFLOW_ZONA}" \
  --machine-type="${VM_AIRFLOW_MAQUINA}" \
  --service-account="${SA_AIRFLOW_EMAIL}" \
  --scopes=cloud-platform \
  --image-family="${IMAGEM_FAMILIA}" \
  --image-project="${IMAGEM_PROJETO}" \
  --boot-disk-size="${DISCO_GB}GB" \
  --boot-disk-type=pd-balanced \
  --shielded-secure-boot \
  --labels=frente=c

log "Pronto. Instale o Airflow (leva uns 10 minutos):"
echo "  gcloud compute ssh ${VM_AIRFLOW} --zone ${VM_AIRFLOW_ZONA} -- 'bash -s' < orchestration/infra/04_instalar_airflow.sh"
