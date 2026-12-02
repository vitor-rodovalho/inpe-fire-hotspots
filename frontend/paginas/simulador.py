"""Simulador: um foco hipotético mandado ao POST /predict da API no Cloud Run.

É a única página que chama a API (manifesto, seção 12). O token vem do Secret
Manager pelo Cloud Run (--set-secrets no frontend/deploy.sh); na máquina, do
config.local.env. O FRP não entra: é o que o modelo estima.
"""

import datetime as dt
import json

import streamlit as st

from painel import config, cores, formato, simulador, ui

# =============================================================================
# Constantes: um foco típico de queimada na Amazônia em outubro, como exemplo
# =============================================================================
EXEMPLO = {
    "satelite": "NOAA-20",
    "data": dt.date(2026, 10, 14),
    "hora": dt.time(17, 42),
    "lat": -9.51,
    "lon": -56.20,
    "bioma": "Amazônia",
    "numero_dias_sem_chuva": 21,
    "precipitacao": 0.0,
    "risco_fogo": 0.97,
}
SEM_BIOMA = "(sem bioma)"
LIMITES_LAT = (-34.0, 6.0)    # Faixa aproximada do Brasil; a API confere a fronteira
LIMITES_LON = (-74.0, -34.0)
# =============================================================================

st.title("Simulador de foco")
st.caption(
    "Monte um foco hipotético e veja a probabilidade que a API devolve. É a mesma API e o mesmo modelo "
    "que o Dataflow chama no streaming, só que um foco por vez (POST /predict)."
)
ui.rodape_dataset()

if not config.API_URL or not config.API_TOKEN:
    st.warning("Simulador sem API configurada: defina API_URL e API_TOKEN (veja frontend/README.md).")

with st.form("foco"):
    esquerda, direita = st.columns(2)
    satelite = esquerda.selectbox("Satélite", config.SATELITES, index=config.SATELITES.index(EXEMPLO["satelite"]))
    data = esquerda.date_input("Data da detecção (UTC)", EXEMPLO["data"])
    hora = esquerda.time_input("Hora da detecção (UTC)", EXEMPLO["hora"], step=dt.timedelta(minutes=10))
    lat = esquerda.number_input("Latitude", *LIMITES_LAT, value=EXEMPLO["lat"], format="%.4f")
    lon = esquerda.number_input("Longitude", *LIMITES_LON, value=EXEMPLO["lon"], format="%.4f")
    bioma = direita.selectbox("Bioma", [*config.BIOMAS, SEM_BIOMA], index=config.BIOMAS.index(EXEMPLO["bioma"]))
    dias_sem_chuva = direita.number_input("Dias sem chuva", 0, 365, value=EXEMPLO["numero_dias_sem_chuva"])
    precipitacao = direita.number_input("Precipitação (mm)", 0.0, 500.0, value=EXEMPLO["precipitacao"], step=0.5)
    risco_fogo = direita.slider("Risco de fogo", 0.0, 1.0, value=EXEMPLO["risco_fogo"], step=0.01)
    enviado = st.form_submit_button("Prever", type="primary")

if enviado:
    foco = simulador.montar_foco(
        satelite=satelite,
        data_hora=dt.datetime.combine(data, hora),
        lat=lat,
        lon=lon,
        bioma=None if bioma == SEM_BIOMA else bioma,
        numero_dias_sem_chuva=float(dias_sem_chuva),
        precipitacao=precipitacao,
        risco_fogo=risco_fogo,
    )
    try:
        with st.spinner("Chamando a API (a primeira chamada pode levar alguns segundos, se a API estiver dormindo)"):
            resposta, ms = simulador.prever(foco)
    except simulador.ErroApi as erro:
        st.error(str(erro))
    else:
        probabilidade = resposta["probabilidade_intenso"]
        cor = cores.cor_hex(cores.cor_probabilidade(probabilidade))
        colunas = st.columns(3)
        colunas[0].metric("Probabilidade de ser intenso", formato.percentual(probabilidade))
        colunas[1].metric("Classe (limiar 0,5)", "intenso" if resposta["intenso"] else "não intenso")
        colunas[2].metric("Tempo da chamada", f"{formato.inteiro(ms)} ms")
        st.markdown(
            f'<div style="height:12px;border-radius:6px;background:linear-gradient(90deg,{cor} '
            f'{probabilidade:.0%}, rgba(128,128,128,.2) {probabilidade:.0%})"></div>',
            unsafe_allow_html=True,
        )
        st.caption(f"Modelo {resposta.get('versao_modelo', '?')}.")
    with st.expander("Corpo enviado à API"):
        st.code(json.dumps(foco, ensure_ascii=False, indent=2), language="json")
