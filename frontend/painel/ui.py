"""Peças de tela usadas por mais de uma página."""

import logging
from collections.abc import Callable
from typing import TypeVar

import streamlit as st
from google.api_core import exceptions as erros_google
from google.auth import exceptions as erros_autenticacao

from painel import config

log = logging.getLogger(__name__)
T = TypeVar("T")

ERROS_BIGQUERY = (erros_google.GoogleAPICallError, erros_google.RetryError, erros_autenticacao.GoogleAuthError)

# O que o tema do .streamlit/config.toml não cobre: o código em linha, que o
# tema escuro pinta de verde, fica no laranja claro da paleta dos slides.
ESTILO = """
<style>
  :not(pre) > code { color: #ffb38a !important; }
</style>
"""


def estilo() -> None:
    """Aplica o ESTILO. Vai no app.py, que roda antes de cada página."""
    st.markdown(ESTILO, unsafe_allow_html=True)



def carregar(funcao: Callable[..., T], *argumentos) -> T | None:
    """Roda uma consulta do painel. Se o BigQuery falhar, mostra o erro e devolve None.

    Uma página com uma consulta quebrada não derruba as outras partes da tela.
    """
    try:
        return funcao(*argumentos)
    except erros_google.NotFound as erro:
        log.warning("View não encontrada: %s", erro)
        st.error(
            f"Uma view não existe no dataset `{config.DATASET}`. Crie as views de sql/gold/ "
            f"(veja sql/README.md).\n\n{erro.message}"
        )
    except ERROS_BIGQUERY as erro:
        log.exception("Consulta ao BigQuery falhou")
        st.error(f"A consulta ao BigQuery falhou: {erro}")
    return None


def rodape_dataset() -> None:
    """Mostra na barra lateral de onde o painel está lendo."""
    st.sidebar.caption(f"Projeto `{config.PROJECT_ID}`, dataset `{config.DATASET}`. Horários em UTC.")
    if config.DATASET != "focos":
        st.sidebar.warning(f"Lendo o dataset de teste `{config.DATASET}`, não o de produção.")
