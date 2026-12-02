#!/usr/bin/env bash
# Instala o Airflow DENTRO da VM: Docker, o repositório e os contêineres.
#
# Roda na VM, não na sua máquina. A partir da raiz do repositório:
#   gcloud compute ssh vm-airflow-focos --zone us-central1-a -- 'bash -s' < orchestration/infra/04_instalar_airflow.sh
# Outro branch (o padrão é a main):
#   gcloud compute ssh vm-airflow-focos --zone us-central1-a -- 'RAMO=frente-c-airflow bash -s' < orchestration/infra/04_instalar_airflow.sh
#
# O que faz:
#   1. Instala o Docker e o plugin compose pelo repositório oficial do Docker;
#   2. Clona (ou atualiza) o repositório em /opt/focos/inpe-fire-hotspots;
#   3. Gera o orchestration/.env com chaves aleatórias e a senha do admin
#      (só na primeira vez; a senha aparece uma vez só, no fim);
#   4. Constrói a imagem (uns 10 minutos na primeira vez) e sobe o Airflow.
#
# Não carrega o infra/common.sh: na primeira execução o repositório ainda não
# está na VM. Rodar de novo atualiza o código e reinicia os contêineres, sem
# perder o histórico (o banco fica num volume do Docker).
set -euo pipefail

REPO_URL="${REPO_URL:-https://github.com/vitor-rodovalho/inpe-fire-hotspots.git}"
RAMO="${RAMO:-main}"
PASTA_BASE=/opt/focos
PASTA_REPO="${PASTA_BASE}/inpe-fire-hotspots"
USUARIO_ADMIN=admin

log() { printf '\n[%s] %s\n' "$(date +%H:%M:%S)" "$*"; }

# --- 1. Docker -----------------------------------------------------------------
if ! command -v docker >/dev/null 2>&1; then
  log "Instalando o Docker"
  sudo apt-get update -q
  sudo apt-get install -y -q ca-certificates curl gnupg git
  sudo install -m 0755 -d /etc/apt/keyrings
  curl -fsSL https://download.docker.com/linux/debian/gpg | sudo gpg --dearmor --yes -o /etc/apt/keyrings/docker.gpg
  sudo chmod a+r /etc/apt/keyrings/docker.gpg
  echo "deb [arch=$(dpkg --print-architecture) signed-by=/etc/apt/keyrings/docker.gpg] \
https://download.docker.com/linux/debian $(. /etc/os-release && echo "${VERSION_CODENAME}") stable" \
    | sudo tee /etc/apt/sources.list.d/docker.list >/dev/null
  sudo apt-get update -q
  sudo apt-get install -y -q docker-ce docker-ce-cli containerd.io docker-buildx-plugin docker-compose-plugin
else
  log "Docker já instalado: $(docker --version)"
fi
command -v git >/dev/null 2>&1 || sudo apt-get install -y -q git

# --- 2. Repositório ------------------------------------------------------------
sudo mkdir -p "${PASTA_BASE}"
sudo chown "$(id -u):$(id -g)" "${PASTA_BASE}"
if [[ -d "${PASTA_REPO}/.git" ]]; then
  log "Atualizando o repositório (${RAMO})"
  git -C "${PASTA_REPO}" fetch --prune origin
  git -C "${PASTA_REPO}" checkout "${RAMO}"
  git -C "${PASTA_REPO}" pull --ff-only origin "${RAMO}"
else
  log "Clonando ${REPO_URL} (${RAMO})"
  git clone --branch "${RAMO}" "${REPO_URL}" "${PASTA_REPO}"
fi

# --- 3. .env -------------------------------------------------------------------
cd "${PASTA_REPO}/orchestration"
SENHA_NOVA=""
if [[ ! -f .env ]]; then
  log "Gerando orchestration/.env"
  SENHA_NOVA=$(openssl rand -hex 12)
  {
    echo "AIRFLOW_UID=$(id -u)"
    # Chave Fernet: 32 bytes em base64 "url-safe"
    echo "FERNET_KEY=$(openssl rand -base64 32 | tr '+/' '-_')"
    echo "AIRFLOW__API_AUTH__JWT_SECRET=$(openssl rand -hex 32)"
    echo "_AIRFLOW_WWW_USER_USERNAME=${USUARIO_ADMIN}"
    echo "_AIRFLOW_WWW_USER_PASSWORD=${SENHA_NOVA}"
  } > .env
  chmod 600 .env
fi
mkdir -p logs config

# --- 4. Contêineres ------------------------------------------------------------
log "Construindo a imagem (a primeira vez leva uns 10 minutos)"
sudo docker compose build
log "Preparando o banco e o usuário admin"
sudo docker compose up airflow-init
log "Subindo o Airflow"
sudo docker compose up -d

log "Pronto. Contêineres:"
sudo docker compose ps --format 'table {{.Service}}\t{{.Status}}'
echo
echo "Na sua máquina, abra o túnel e acesse http://localhost:8080:"
echo "  bash orchestration/infra/tunel.sh"
if [[ -n "${SENHA_NOVA}" ]]; then
  echo
  echo "Usuário: ${USUARIO_ADMIN}   Senha: ${SENHA_NOVA}"
  echo "(anote: ela não aparece de novo; fica em ${PASTA_REPO}/orchestration/.env)"
fi
echo "Um usuário para cada integrante: bash orchestration/infra/05_usuarios_airflow.sh nome1 nome2 ..."
