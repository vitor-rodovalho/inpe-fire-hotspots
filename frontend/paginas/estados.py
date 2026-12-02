"""Agregados por estado e por janela de 1 h da detecção, com a previsão da API.

Lê a vw_previsoes_janela (Gold). Previsão e medição nunca se somam: os
previstos intensos contam todos os focos com previsão, e os intensos reais só
os focos com FRP; para comparar os dois na mesma base, há a coluna dos
previstos intensos entre os focos com FRP.
"""

import datetime as dt

import altair as alt
import streamlit as st

from painel import agregados, config, consultas, formato, ui

# =============================================================================
# Constantes
# =============================================================================
QTD_ESTADOS_GRAFICO = 12
# =============================================================================


def intervalo_padrao() -> tuple[dt.date, dt.date]:
    """Os dias dos focos que chegaram nas últimas 24 h; sem eles, o primeiro dia do streaming."""
    primeiro, ultimo = ui.carregar(consultas.carregar_dias_recentes) or (None, None)
    if primeiro is None:
        corte = dt.date.fromisoformat(config.DATA_CORTE)
        return corte, corte
    return primeiro, ultimo


st.title("Focos por estado")
st.caption(
    "Por janela de 1 h do horário da detecção, como as janelas do Dataflow, com a previsão da API "
    "(vw_previsoes_janela). Intensos reais só existem nos focos com FRP medido."
)
ui.rodape_dataset()

padrao = intervalo_padrao()
dias = st.date_input("Dias de detecção", value=padrao, min_value=dt.date.fromisoformat(config.DATA_CORTE))
if not isinstance(dias, (tuple, list)) or len(dias) != 2:
    st.info("Escolha o primeiro e o último dia.")
    st.stop()

janelas = ui.carregar(consultas.carregar_janelas, dias[0], dias[1])
if janelas is None:
    st.stop()
if janelas.empty:
    st.info("Nenhum foco de streaming nesses dias.")
    st.stop()

estados = agregados.por_estado(janelas)
total = estados[agregados.COLUNAS_SOMA_JANELA].sum()
colunas = st.columns(4)
colunas[0].metric("Focos", formato.inteiro(total["qtd_focos"]))
colunas[1].metric("Previstos intensos", formato.inteiro(total["qtd_previstos_intensos"]))
colunas[2].metric(
    "Intensos reais (com FRP)", formato.inteiro(total["qtd_intensos_reais"]),
    help="Só os focos de satélites que medem o FRP (uso = 'avaliacao')",
)
colunas[3].metric(
    "Previstos intensos (com FRP)", formato.inteiro(total["qtd_previstos_intensos_avaliacao"]),
    help="A previsão nos mesmos focos com FRP, para comparar com os intensos reais",
)

st.subheader(f"Os {QTD_ESTADOS_GRAFICO} estados com mais focos")
principais = estados.head(QTD_ESTADOS_GRAFICO)
comparacao = principais.melt(
    id_vars="estado",
    value_vars=["qtd_intensos_reais", "qtd_previstos_intensos_avaliacao"],
    var_name="medida",
    value_name="focos",
).replace({"medida": {
    "qtd_intensos_reais": "Intensos reais",
    "qtd_previstos_intensos_avaliacao": "Previstos intensos",
}})
grafico = alt.Chart(comparacao).mark_bar().encode(
    x=alt.X("focos:Q", title="Focos com FRP"),
    y=alt.Y("estado:N", sort=list(principais["estado"]), title=None),
    yOffset="medida:N",
    color=alt.Color("medida:N", title=None, legend=alt.Legend(orient="top")),
    tooltip=["estado", "medida", "focos"],
)
st.altair_chart(grafico, use_container_width=True)

st.subheader("Focos e previstos intensos por janela de 1 h")
por_janela = janelas.groupby("inicio_janela", as_index=False)[["qtd_focos", "qtd_previstos_intensos"]].sum()
st.line_chart(
    por_janela.rename(columns={"qtd_focos": "Focos", "qtd_previstos_intensos": "Previstos intensos"}),
    x="inicio_janela", y=["Focos", "Previstos intensos"], x_label="Início da janela (UTC)", y_label="Focos",
)

st.subheader("Tabela por estado")
st.dataframe(
    estados,
    hide_index=True,
    column_config={
        "estado": "Estado",
        "qtd_focos": "Focos",
        "qtd_com_previsao": "Com previsão",
        "qtd_previstos_intensos": "Previstos intensos",
        "prob_media": st.column_config.NumberColumn("Prob. média", format="percent"),
        "qtd_com_frp": "Com FRP",
        "qtd_intensos_reais": "Intensos reais",
        "qtd_previstos_intensos_avaliacao": "Previstos intensos (com FRP)",
    },
)
