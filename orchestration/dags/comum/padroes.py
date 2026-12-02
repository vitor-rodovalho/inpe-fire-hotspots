"""Padrões de todas as DAGs da Frente C (manifesto, seção 8).

Toda DAG tem doc_md (a docstring do próprio arquivo), retries com espera
crescente, catchup=False, tags e on_failure_callback de alerta por e-mail.
O teste orchestration/tests/test_dags.py confere isso em todas.
"""

import datetime as dt

from comum import alertas

# =============================================================================
# Constantes
# =============================================================================
# Data de referência das agendas; com catchup=False, nada antes de hoje roda
INICIO = dt.datetime(2026, 11, 1, tzinfo=dt.timezone.utc)
DONO = "frente-c"
TAGS = ["focos", "frente-c"]
ESPERA_MAXIMA = dt.timedelta(minutes=30)
# =============================================================================


def argumentos(tentativas: int = 2, espera_min: float = 5) -> dict:
    """default_args comuns: tentativas com espera exponencial e alerta na falha."""
    return {
        "owner": DONO,
        "retries": tentativas,
        "retry_delay": dt.timedelta(minutes=espera_min),
        "retry_exponential_backoff": True,
        "max_retry_delay": ESPERA_MAXIMA,
        "on_failure_callback": alertas.ao_falhar,
    }


def tags(*extras: str) -> list[str]:
    return [*TAGS, *extras]
