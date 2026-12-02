"""
### focos_desligar_ambiente: drena o Dataflow e volta a API para 0 (manual)

Rodar no fim de todo teste, ensaio e da apresentação: nada desliga sozinho e
o orçamento só avisa por e-mail.

- **`drenar`**: drena os jobs ativos cujo nome começa com `focos-streaming`
  (para de ler o Pub/Sub, termina o que estava em andamento, inclusive as
  janelas abertas, e desliga os workers). O operador busca pelo prefixo, então
  drena também o job de teste da Frente A (`focos-streaming-teste`, de
  `pipeline/template_run.sh --teste`): desligar o ambiente desliga tudo que
  cobra. Sem job ativo, não faz nada.
- **`esperar_drenado`**: espera não haver mais nenhum desses jobs ativo.
- **`api_min_0`**: API sem instância sempre ligada
  (`api/instancias_minimas.sh 0`, da Frente B).

Com o Dataflow desligado, a `focos_ingestao_diaria` continua baixando os
dias (sem publicar) e a `focos_saude` trata a fila vazia como `ok`.
A VM do Airflow é parada à mão: `bash orchestration/infra/vm.sh parar`.
"""

import datetime as dt

from airflow.providers.google.cloud.operators.dataflow import DataflowStopJobOperator

from comum import config, gcp, padroes
from comum.compat import DAG, BashOperator, PokeReturnValue, task

# =============================================================================
# Constantes
# =============================================================================
ESPERA_DRENO = dt.timedelta(minutes=30)  # Drenar um job de streaming leva alguns minutos
# =============================================================================

with DAG(
    dag_id="focos_desligar_ambiente",
    schedule=None,
    start_date=padroes.INICIO,
    catchup=False,
    max_active_runs=1,
    default_args=padroes.argumentos(tentativas=2, espera_min=2),
    tags=padroes.tags("ambiente", "custo"),
    doc_md=__doc__,
) as dag:
    api_min_0 = BashOperator(
        task_id="api_min_0",
        bash_command="bash api/instancias_minimas.sh 0",
        cwd=str(config.PASTA_REPO),
    )

    drenar = DataflowStopJobOperator(
        task_id="drenar",
        project_id=config.valor("PROJECT_ID"),
        location=config.valor("REGIAO"),
        job_name_prefix=config.valor("DATAFLOW_JOB"),  # Prefixo: inclui focos-streaming-teste
        drain_pipeline=True,
    )

    @task.sensor(poke_interval=30, timeout=ESPERA_DRENO.total_seconds(), mode="reschedule")
    def esperar_drenado() -> PokeReturnValue:
        ativos = gcp.jobs_ativos()
        print(f"Jobs ativos: {ativos or 'nenhum'}")
        return PokeReturnValue(is_done=not ativos, xcom_value=ativos)

    drenar >> esperar_drenado()
