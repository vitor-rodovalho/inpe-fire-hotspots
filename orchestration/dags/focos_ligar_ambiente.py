"""
### focos_ligar_ambiente: sobe o Dataflow e aquece a API (manual)

Rodar uma hora antes de uma demo ou de um ensaio. Duas pontas em paralelo:

- **API**: `api_min_1` põe 1 instância sempre ligada (sem cold start) e chama
  o `/health`. Reaproveita o `api/instancias_minimas.sh` da Frente B.
- **Dataflow**: `escolher_modo` decide como subir o job `focos-streaming`:
  - já tem um job ativo: não faz nada (`ja_rodando`);
  - o Flex Template da Frente A existe em `DATAFLOW_TEMPLATE` (publicado por
    `pipeline/template_build.sh`): `montar_pedido_template` (com a URL da API)
    e `subir_por_template`. O pedido é o mesmo do `pipeline/template_run.sh`,
    com os nomes de parâmetro do `pipeline/metadata.json`;
  - senão: `subir_por_script`, que roda o `pipeline/deploy.sh` da Frente A
    (o mesmo pipeline, sem o template). Quando o template for publicado, a
    DAG passa a usá-lo sozinha, sem mudar nada aqui.

  Depois, `esperar_rodando` espera o estado `JOB_STATE_RUNNING`.

Custo: o Dataflow fica em uns US$ 0,25 por hora e a instância mínima da API
cobra enquanto ligada. Desligue com **`focos_desligar_ambiente`** no fim.
"""

import datetime as dt
import os

from airflow.providers.google.cloud.operators.dataflow import DataflowStartFlexTemplateOperator

from comum import config, gcp, padroes
from comum.compat import DAG, BashOperator, EmptyOperator, PokeReturnValue, task

# =============================================================================
# Constantes
# =============================================================================
PYTHON_BEAM = "/opt/venv-beam/bin"  # Venv do Beam na imagem (orchestration/Dockerfile)
ESPERA_JOB = dt.timedelta(minutes=20)  # O Dataflow leva uns 5 a 10 minutos para ficar RUNNING
# =============================================================================

with DAG(
    dag_id="focos_ligar_ambiente",
    schedule=None,
    start_date=padroes.INICIO,
    catchup=False,
    max_active_runs=1,
    default_args=padroes.argumentos(tentativas=1, espera_min=2),
    tags=padroes.tags("ambiente", "custo"),
    doc_md=__doc__,
) as dag:
    api_min_1 = BashOperator(
        task_id="api_min_1",
        bash_command="bash api/instancias_minimas.sh 1",
        cwd=str(config.PASTA_REPO),
    )

    @task.branch
    def escolher_modo() -> str:
        estado = gcp.estado_dataflow()
        if estado is not None:
            print(f"Já existe um job ativo ({estado}): nada a subir.")
            return "ja_rodando"
        if gcp.existe(config.valor("DATAFLOW_TEMPLATE")):
            print("Flex Template encontrado: subindo por ele.")
            return "montar_pedido_template"
        print("Sem Flex Template publicado: subindo com pipeline/deploy.sh.")
        return "subir_por_script"

    ja_rodando = EmptyOperator(task_id="ja_rodando")

    @task
    def montar_pedido_template() -> dict:
        """O pedido leva a URL da API, que só se calcula em execução (número do projeto)."""
        return config.corpo_flex_template(api_url=gcp.url_api())

    pedido_template = montar_pedido_template()

    subir_por_template = DataflowStartFlexTemplateOperator(
        task_id="subir_por_template",
        project_id=config.valor("PROJECT_ID"),
        location=config.valor("REGIAO"),
        body=pedido_template,
        wait_until_finished=False,  # Job de streaming nunca termina
        retries=0,  # Repetir poderia subir dois jobs
        # Sem isto o operador acrescenta um sufixo aleatório ao nome, e as DAGs
        # procuram o job pelo nome exato (DATAFLOW_JOB)
        append_job_name=False,
    )

    subir_por_script = BashOperator(
        task_id="subir_por_script",
        # O espaço no fim é de propósito: um comando terminado em ".sh" seria
        # lido pelo Airflow como nome de um arquivo de template
        bash_command="bash pipeline/deploy.sh ",
        cwd=str(config.PASTA_REPO),
        env={"PATH": f"{PYTHON_BEAM}:{os.environ.get('PATH', '')}"},
        append_env=True,
        retries=0,  # O deploy.sh recusa subir um segundo job, mas não vale arriscar
    )

    @task.sensor(poke_interval=30, timeout=ESPERA_JOB.total_seconds(), mode="reschedule",
                 trigger_rule="none_failed_min_one_success")
    def esperar_rodando() -> PokeReturnValue:
        estado = gcp.estado_dataflow()
        print(f"Estado do job: {estado}")
        return PokeReturnValue(is_done=estado == "JOB_STATE_RUNNING", xcom_value=estado)

    rodando = esperar_rodando()
    escolher_modo() >> [ja_rodando, pedido_template, subir_por_script]
    [ja_rodando, subir_por_template, subir_por_script] >> rodando
