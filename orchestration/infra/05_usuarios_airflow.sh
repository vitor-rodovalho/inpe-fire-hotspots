#!/usr/bin/env bash
# Cria um usuário do Airflow para cada integrante, com papel Admin e senha
# aleatória (mostrada uma vez só). Usuário que já existe é pulado.
#
# Roda na sua máquina e executa o comando dentro da VM, por SSH:
#   bash orchestration/infra/05_usuarios_airflow.sh acsa vitor fulano ciclano
#
# Para trocar uma senha, entre na interface com o próprio usuário (Your Profile).
source "$(dirname "$0")/../../infra/common.sh"

PASTA_ORQUESTRACAO=/opt/focos/inpe-fire-hotspots/orchestration
PAPEL=Admin

if [[ $# -eq 0 ]]; then
  echo "Uso: bash orchestration/infra/05_usuarios_airflow.sh nome1 [nome2 ...]" >&2
  exit 1
fi

for nome in "$@"; do
  senha=$(python3 -c "import secrets; print(secrets.token_hex(8))")
  # Sem e-mail real: o Airflow exige um, e o alerta não usa este campo
  comando="cd ${PASTA_ORQUESTRACAO} && sudo docker compose run --rm airflow-cli airflow users create \
    --username ${nome} --password ${senha} --role ${PAPEL} \
    --firstname ${nome} --lastname focos --email ${nome}@focos.invalid"
  saida=$(gcloud compute ssh "${VM_AIRFLOW}" --zone="${VM_AIRFLOW_ZONA}" --command="${comando}" 2>&1 || true)
  if grep -qi "already exist" <<< "${saida}"; then
    echo "  ${nome}: já existe, pulado."
  elif grep -qi "created with role" <<< "${saida}"; then   # Frase do Airflow (o Docker também escreve "Created")
    echo "  ${nome}: criado. Senha: ${senha}"
  else
    echo "  ${nome}: ERRO ao criar. Saída do Airflow:" >&2
    echo "${saida}" | tail -n 20 >&2
  fi
done
echo
echo "Mande a senha de cada um por mensagem privada. Acesso: bash orchestration/infra/tunel.sh"
