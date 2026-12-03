"""As 6 DAGs carregam sem erro e seguem as regras do manifesto (seção 8).

Precisa do Airflow: roda dentro do contêiner
  docker compose run --rm airflow-cli python -m pytest /opt/focos/repo/orchestration/tests
Fora dele, estes testes são pulados.
"""

from pathlib import Path

import pytest

pytest.importorskip("airflow")
pytest.importorskip("airflow.providers.google")

try:  # Airflow 3.1 em diante
    from airflow.dag_processing.dagbag import DagBag  # noqa: E402
except ImportError:  # Airflow 2.10 e 3.0
    from airflow.models import DagBag  # noqa: E402

PASTA_DAGS = Path(__file__).resolve().parents[1] / "dags"
DAGS_ESPERADAS = {
    "focos_ingestao_diaria",
    "focos_reprocessamento_batch",
    "focos_reinferencia",
    "focos_saude",
    "focos_ligar_ambiente",
    "focos_desligar_ambiente",
}


@pytest.fixture(scope="module")
def dagbag():
    try:
        return DagBag(dag_folder=str(PASTA_DAGS), include_examples=False)
    except TypeError:  # Airflow 3.4: os exemplos saem só por AIRFLOW__CORE__LOAD_EXAMPLES=false
        return DagBag(dag_folder=str(PASTA_DAGS))


def test_sem_erro_de_importacao(dagbag):
    assert dagbag.import_errors == {}


def test_as_seis_dags_existem(dagbag):
    assert set(dagbag.dag_ids) == DAGS_ESPERADAS


@pytest.mark.parametrize("dag_id", sorted(DAGS_ESPERADAS))
def test_regras_do_manifesto(dagbag, dag_id):
    dag = dagbag.get_dag(dag_id)
    assert dag.doc_md and len(dag.doc_md) > 200, "doc_md explicando a DAG"
    assert dag.catchup is False
    assert "focos" in dag.tags and "frente-c" in dag.tags
    for tarefa in dag.tasks:
        assert tarefa.on_failure_callback, f"{tarefa.task_id} sem alerta de falha"
        assert tarefa.retries is not None


def test_replay_nunca_tem_nova_tentativa(dagbag):
    assert dagbag.get_dag("focos_ingestao_diaria").get_task("publicar").retries == 0


def test_ingestao_e_saude_nunca_rodam_em_paralelo(dagbag):
    for dag_id in ("focos_ingestao_diaria", "focos_saude", "focos_reinferencia"):
        assert dagbag.get_dag(dag_id).max_active_runs == 1


def test_template_sobe_com_o_nome_exato_do_job(dagbag):
    """O estado do Dataflow é lido pelo nome exato; um sufixo deixaria o job invisível às DAGs."""
    tarefa = dagbag.get_dag("focos_ligar_ambiente").get_task("subir_por_template")
    assert tarefa.append_job_name is False
