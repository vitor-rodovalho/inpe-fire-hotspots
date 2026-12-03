"""Painel dos focos de calor do INPE (Streamlit no Cloud Run).

Ponto de entrada: monta a navegação entre as páginas de paginas/. Rodar:
  bash frontend/run_local.sh      # na máquina, com o config.env carregado
  bash frontend/deploy.sh         # no Cloud Run, como app-focos-painel
"""

import logging

import streamlit as st

from painel import ui

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s: %(message)s")

st.set_page_config(page_title="Focos de calor do INPE", page_icon=":material/local_fire_department:", layout="wide")
ui.estilo()

paginas = [
    st.Page("paginas/mapa.py", title="Mapa ao vivo", icon=":material/map:", default=True),
    st.Page("paginas/estados.py", title="Por estado", icon=":material/bar_chart:"),
    st.Page("paginas/modelo.py", title="Modelo em produção", icon=":material/monitoring:"),
    st.Page("paginas/saude.py", title="Saúde", icon=":material/health_and_safety:"),
    st.Page("paginas/simulador.py", title="Simulador", icon=":material/science:"),
]
st.navigation(paginas).run()
