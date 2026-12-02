"""Importações que mudaram de lugar entre o Airflow 2.10 e o 3.

As DAGs importam daqui, e não direto do Airflow, para funcionar nas duas
versões: o 3 é o escolhido; o 2.10 é o plano B do manifesto, se o 3 der
trabalho para subir. Trocar de versão não muda nenhuma DAG.
"""

try:  # Airflow 3: Task SDK
    from airflow.sdk import DAG, Param, PokeReturnValue, get_current_context, task
except ImportError:  # Airflow 2.10
    from airflow import DAG
    from airflow.decorators import task
    from airflow.models.param import Param
    from airflow.operators.python import get_current_context
    from airflow.sensors.base import PokeReturnValue

try:  # Airflow 3: operadores básicos no provider "standard"
    from airflow.providers.standard.operators.bash import BashOperator
    from airflow.providers.standard.operators.empty import EmptyOperator
except ImportError:  # Airflow 2.10
    from airflow.operators.bash import BashOperator
    from airflow.operators.empty import EmptyOperator

try:  # Airflow 3: exceções do Task SDK
    from airflow.sdk.exceptions import AirflowException, AirflowFailException, AirflowSkipException
except ImportError:  # Airflow 2.10
    from airflow.exceptions import AirflowException, AirflowFailException, AirflowSkipException

__all__ = [
    "DAG",
    "AirflowException",
    "AirflowFailException",
    "AirflowSkipException",
    "BashOperator",
    "EmptyOperator",
    "Param",
    "PokeReturnValue",
    "get_current_context",
    "task",
]
