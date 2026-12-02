"""Leitura de segredos do Secret Manager, com a conta de serviço da VM.

Sempre dentro de uma tarefa ou de um callback, nunca no topo do arquivo de uma
DAG: o topo roda a cada leitura do arquivo pelo Airflow (a cada poucos
segundos), e cada leitura de segredo é uma chamada paga e lenta.

Segredos usados (docs/contracts.md):
  SEGREDO_API_TOKEN             token Bearer da API (Frente B)
  SEGREDO_ALERTA_SMTP           {"usuario": ..., "senha_app": ...}
  SEGREDO_ALERTA_DESTINATARIOS  ["a@x.com", ...]
"""

import json

from comum import config


def ler(nome_segredo: str) -> str:
    """Valor da versão mais recente do segredo, como texto."""
    projeto = config.valor("PROJECT_ID")
    try:
        from airflow.providers.google.cloud.hooks.secret_manager import GoogleCloudSecretManagerHook
    except ImportError:  # Provider antigo, sem o hook novo: o cliente do Google faz o mesmo
        from google.cloud import secretmanager

        cliente = secretmanager.SecretManagerServiceClient()
        nome = f"projects/{projeto}/secrets/{nome_segredo}/versions/latest"
        return cliente.access_secret_version(name=nome).payload.data.decode("utf-8")
    resposta = GoogleCloudSecretManagerHook().access_secret(secret_id=nome_segredo, project_id=projeto)
    return resposta.payload.data.decode("utf-8")


def ler_json(nome_segredo: str):
    return json.loads(ler(nome_segredo))


def token_api() -> str:
    return ler(config.valor("SEGREDO_API_TOKEN")).strip()
