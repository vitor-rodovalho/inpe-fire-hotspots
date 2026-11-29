#!/usr/bin/env bash
# Guarda o token da API no Secret Manager (segredo SEGREDO_API_TOKEN).
#
# Quem lê o segredo:
#   - o Cloud Run da API, por --set-secrets (api/deploy.sh);
#   - o Dataflow, o Airflow e o painel, pela biblioteca do Secret Manager,
#     cada um com a própria conta de serviço.
# O acesso de leitura dessas contas é dado por infra/12_permissoes_final.sh
# (precisa do dono do projeto).
#
# Sem opção, só cria o que falta, e rodar de novo não muda nada. Se o segredo
# ainda não tiver versão, o valor vem, nesta ordem:
#   1. API_TOKEN do config.local.env;
#   2. o token que o serviço no Cloud Run usa hoje (api/cliente_api.py);
#   3. um token novo, gerado aqui.
# Com --novo, cria uma versão nova (troca o token). O Cloud Run só lê a versão
# nova numa nova revisão: rode bash api/deploy.sh depois.
#
# O token nunca é impresso. Para ver: gcloud secrets versions access latest --secret=SEGREDO_API_TOKEN
#
# Uso:
#   bash infra/10_segredo_token.sh
#   bash infra/10_segredo_token.sh --novo
source "$(dirname "$0")/common.sh"

NOVO=0
case "${1:-}" in
  "") ;;
  --novo) NOVO=1 ;;
  *) echo "Opção desconhecida: $1 (use --novo para trocar o token)" >&2; exit 1 ;;
esac

gravar_no_config_local() {
  local token="$1"
  [[ -f "${RAIZ_REPO}/config.local.env" ]] || cp "${RAIZ_REPO}/config.local.env.example" "${RAIZ_REPO}/config.local.env"
  if grep -q "^API_TOKEN=" "${RAIZ_REPO}/config.local.env"; then
    sed -i "s/^API_TOKEN=.*/API_TOKEN=${token}/" "${RAIZ_REPO}/config.local.env"
  else
    printf '\nAPI_TOKEN=%s\n' "${token}" >> "${RAIZ_REPO}/config.local.env"
  fi
}

gerar_token() { python3 -c "import secrets; print(secrets.token_hex(32))"; }

if gcloud secrets describe "${SEGREDO_API_TOKEN}" >/dev/null 2>&1; then
  log "Segredo ${SEGREDO_API_TOKEN} já existe."
else
  log "Criando o segredo ${SEGREDO_API_TOKEN}"
  gcloud secrets create "${SEGREDO_API_TOKEN}" --replication-policy=automatic \
    --labels=frente=b --quiet
fi

VERSOES=$(gcloud secrets versions list "${SEGREDO_API_TOKEN}" --filter="state=ENABLED" --format="value(name)" 2>/dev/null | wc -l)

if [[ "${NOVO}" == "1" ]]; then
  TOKEN=$(gerar_token)
  ORIGEM="gerado agora (troca de token)"
elif [[ "${VERSOES}" -gt 0 ]]; then
  log "O segredo já tem ${VERSOES} versão(ões) ativa(s); nada a fazer."
  echo "  Para trocar o token: bash infra/10_segredo_token.sh --novo"
  exit 0
elif [[ -n "${API_TOKEN:-}" ]]; then
  TOKEN="${API_TOKEN}"
  ORIGEM="config.local.env"
else
  # O cliente consulta o Cloud Run quando não acha o token no ambiente nem no config.local.env
  TOKEN=$(cd "${RAIZ_REPO}/api" && python3 -c "from cliente_api import ler_token_cloud_run; print(ler_token_cloud_run())")
  ORIGEM="variável do serviço no Cloud Run"
  if [[ -z "${TOKEN}" ]]; then
    TOKEN=$(gerar_token)
    ORIGEM="gerado agora (nenhum token encontrado)"
  fi
fi

log "Gravando nova versão de ${SEGREDO_API_TOKEN} (origem: ${ORIGEM})"
# printf sem quebra de linha: o segredo guarda exatamente o token
printf '%s' "${TOKEN}" | gcloud secrets versions add "${SEGREDO_API_TOKEN}" --data-file=- --quiet >/dev/null
gravar_no_config_local "${TOKEN}"
echo "  Também em config.local.env (fora do Git)."

if [[ "${NOVO}" == "1" ]]; then
  echo "  O token antigo continua valendo até a próxima revisão da API: rode bash api/deploy.sh"
fi
log "Pronto. Falta o dono do projeto dar acesso de leitura: bash infra/12_permissoes_final.sh"
