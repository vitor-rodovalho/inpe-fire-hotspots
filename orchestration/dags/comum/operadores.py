"""Operadores do provider do Google com pequenos ajustes para estas DAGs."""

from airflow.providers.google.cloud.operators.cloud_run import CloudRunExecuteJobOperator

from comum import config

# =============================================================================
# Constantes
# =============================================================================
INTERVALO_CONSULTA_S = 15  # De quanto em quanto tempo o Airflow olha a execução do Job
# =============================================================================


class ExecutarJob(CloudRunExecuteJobOperator):
    """CloudRunExecuteJobOperator com "overrides" sempre resolvido em tempo de execução.

    Os argumentos de cada execução (dia, mês, tópico) saem de uma tarefa
    anterior. Algumas versões do provider não listam "overrides" entre os
    campos de template; aqui ele entra sempre, para o valor da tarefa anterior
    ser resolvido antes de ir ao Cloud Run.
    """

    template_fields = tuple(dict.fromkeys((*CloudRunExecuteJobOperator.template_fields, "overrides")))

    def __init__(self, *, job_name: str, argumentos, **kwargs):
        kwargs.setdefault("deferrable", True)
        kwargs.setdefault("polling_period_seconds", INTERVALO_CONSULTA_S)
        super().__init__(
            project_id=config.valor("PROJECT_ID"),
            region=config.valor("REGIAO"),
            job_name=job_name,
            overrides={"container_overrides": [{"args": argumentos}]},
            **kwargs,
        )
