"""Alertas por e-mail, pelo SMTP do Gmail de uma conta do projeto.

Um módulo só para todas as DAGs (manifesto, seção 8):
  - ao_falhar: on_failure_callback de toda tarefa, depois das tentativas;
  - avisar_mudancas: a focos_saude, quando uma verificação passa a falhar ou
    volta ao normal (só na mudança, para não lotar a caixa a cada 15 minutos).

Assunto começa com [focos][FALHA] ou [focos][OK], para filtrar na caixa de
entrada. Porta 587 com STARTTLS: o Compute Engine bloqueia a porta 25.
Usuário, senha de app e destinatários vêm do Secret Manager (segredos.py).
"""

import logging
import smtplib
from email.message import EmailMessage

from comum import config, segredos

log = logging.getLogger(__name__)

# =============================================================================
# Constantes
# =============================================================================
PREFIXO_FALHA = "[focos][FALHA]"
PREFIXO_OK = "[focos][OK]"
TIMEOUT_SMTP_S = 30
# =============================================================================


def link_execucao(dag_id: str, run_id: str) -> str:
    """Link da execução na interface (aberta pelo túnel SSH, orchestration/infra/tunel.sh)."""
    return f"{config.valor('AIRFLOW_URL_INTERFACE')}/dags/{dag_id}/runs/{run_id}"


def montar_email(remetente: str, destinatarios: list[str], assunto: str, corpo: str) -> EmailMessage:
    mensagem = EmailMessage()
    mensagem["From"] = remetente
    mensagem["To"] = ", ".join(destinatarios)
    mensagem["Subject"] = assunto
    mensagem.set_content(corpo)
    return mensagem


def enviar(assunto: str, corpo: str) -> None:
    """Manda um e-mail aos destinatários do segredo. Erro de SMTP sobe para quem chamou."""
    credenciais = segredos.ler_json(config.valor("SEGREDO_ALERTA_SMTP"))
    destinatarios = segredos.ler_json(config.valor("SEGREDO_ALERTA_DESTINATARIOS"))
    mensagem = montar_email(credenciais["usuario"], destinatarios, assunto, corpo)
    with smtplib.SMTP(
        config.valor("ALERTA_SMTP_HOST"), config.inteiro("ALERTA_SMTP_PORTA"), timeout=TIMEOUT_SMTP_S
    ) as servidor:
        servidor.starttls()
        servidor.login(credenciais["usuario"], credenciais["senha_app"])
        servidor.send_message(mensagem)
    log.info("E-mail enviado a %d destinatário(s): %s", len(destinatarios), assunto)


def texto_falha_tarefa(dag_id: str, task_id: str, run_id: str, erro: object, tentativas: int | None) -> tuple[str, str]:
    assunto = f"{PREFIXO_FALHA} {dag_id}.{task_id}"
    corpo = "\n".join(
        [
            f"A tarefa {task_id} da DAG {dag_id} falhou" + (f" depois de {tentativas} tentativa(s)." if tentativas else "."),
            "",
            f"Execução: {run_id}",
            f"Erro: {erro}",
            "",
            f"Link (com o túnel aberto): {link_execucao(dag_id, run_id)}",
        ]
    )
    return assunto, corpo


def ao_falhar(context: dict) -> None:
    """on_failure_callback das tarefas. Nunca levanta erro: um alerta que falha só vai para o log."""
    try:
        instancia = context.get("ti") or context.get("task_instance")
        dag_id = getattr(instancia, "dag_id", None) or context["dag"].dag_id
        task_id = getattr(instancia, "task_id", "?")
        tentativas = getattr(instancia, "try_number", None)
        assunto, corpo = texto_falha_tarefa(dag_id, task_id, context.get("run_id", "?"), context.get("exception"), tentativas)
        enviar(assunto, corpo)
    except Exception:  # noqa: BLE001 - o callback não pode derrubar nada
        log.exception("Não foi possível mandar o e-mail de falha")


def texto_mudancas(novas_falhas: list[dict], recuperadas: list[dict], dag_id: str, run_id: str) -> tuple[str, str]:
    """Um e-mail por execução da focos_saude, com todas as mudanças dela."""
    if novas_falhas:
        nomes = ", ".join(item["verificacao"] for item in novas_falhas)
        assunto = f"{PREFIXO_FALHA} {nomes}"
    else:
        nomes = ", ".join(item["verificacao"] for item in recuperadas)
        assunto = f"{PREFIXO_OK} {nomes} de volta ao normal"
    linhas = []
    for titulo, itens in (("Passaram a falhar", novas_falhas), ("Voltaram ao normal", recuperadas)):
        if itens:
            linhas.append(f"{titulo}:")
            linhas += [f"  - {i['verificacao']}: {i['status']} (valor {i['valor']}) {i['detalhe']}" for i in itens]
            linhas.append("")
    linhas += [f"Execução: {dag_id} / {run_id}", f"Link (com o túnel aberto): {link_execucao(dag_id, run_id)}"]
    return assunto, "\n".join(linhas)


def avisar_mudancas(novas_falhas: list[dict], recuperadas: list[dict], dag_id: str, run_id: str) -> None:
    if not novas_falhas and not recuperadas:
        return
    assunto, corpo = texto_mudancas(novas_falhas, recuperadas, dag_id, run_id)
    enviar(assunto, corpo)
