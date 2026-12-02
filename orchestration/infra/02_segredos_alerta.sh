#!/usr/bin/env bash
# Guarda no Secret Manager os dois segredos do alerta por e-mail, lidos do
# config.local.env (fora do Git):
#
#   SEGREDO_ALERTA_SMTP           {"usuario": ALERTA_SMTP_USUARIO, "senha_app": ALERTA_SMTP_SENHA_APP}
#   SEGREDO_ALERTA_DESTINATARIOS  ["a@x.com", "b@y.com"]  (de ALERTA_DESTINATARIOS)
#
# As DAGs leem os dois dentro das tarefas (orchestration/dags/comum/segredos.py).
# Trocar um destinatário: mude o config.local.env e rode de novo, ou crie uma
# versão nova pelo console da GCP. Nada de deploy nem SSH.
#
# O papel de Editor cria segredos, mas não lê o valor deles. Para saber se o
# valor mudou sem ler, o segredo guarda no rótulo "conteudo" o começo do
# SHA-256 do valor: rodar de novo com o mesmo valor não cria versão nova.
# Nenhum valor é impresso.
#
# A leitura pela conta do Airflow é dada por orchestration/infra/01_conta_servico.sh
# (dono do projeto).
#
# Uso: bash orchestration/infra/02_segredos_alerta.sh
source "$(dirname "$0")/../../infra/common.sh"

TAMANHO_RESUMO=16   # Caracteres do SHA-256 guardados no rótulo

exigir_variavel ALERTA_SMTP_USUARIO
exigir_variavel ALERTA_SMTP_SENHA_APP
exigir_variavel ALERTA_DESTINATARIOS

# JSON montado pelo Python, que escapa aspas e acentos direito
VALOR_SMTP=$(python3 -c 'import json, os; print(json.dumps({"usuario": os.environ["ALERTA_SMTP_USUARIO"], "senha_app": os.environ["ALERTA_SMTP_SENHA_APP"].replace(" ", "")}))')
VALOR_DESTINATARIOS=$(python3 -c 'import json, os; print(json.dumps(os.environ["ALERTA_DESTINATARIOS"].split()))')

resumo() { printf '%s' "$1" | sha256sum | cut -c1-"${TAMANHO_RESUMO}"; }

gravar_segredo() {
  local nome="$1" valor="$2" novo atual
  novo=$(resumo "${valor}")
  if ! gcloud secrets describe "${nome}" >/dev/null 2>&1; then
    log "Criando o segredo ${nome}"
    gcloud secrets create "${nome}" --replication-policy=automatic --labels=frente=c --quiet >/dev/null
  fi
  atual=$(gcloud secrets describe "${nome}" --format="value(labels.conteudo)")
  if [[ "${atual}" == "${novo}" ]]; then
    log "${nome}: valor igual ao da última versão, nada a fazer."
    return
  fi
  printf '%s' "${valor}" | gcloud secrets versions add "${nome}" --data-file=- --quiet >/dev/null
  gcloud secrets update "${nome}" --update-labels="conteudo=${novo}" --quiet >/dev/null
  log "${nome}: nova versão gravada."
}

gravar_segredo "${SEGREDO_ALERTA_SMTP}" "${VALOR_SMTP}"
gravar_segredo "${SEGREDO_ALERTA_DESTINATARIOS}" "${VALOR_DESTINATARIOS}"

log "Pronto. Falta o dono do projeto dar a leitura: bash orchestration/infra/01_conta_servico.sh"
