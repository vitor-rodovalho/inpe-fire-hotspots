"""Mapa ao vivo: focos que chegaram nas últimas horas, coloridos pela probabilidade da API.

Lê a vw_painel_focos_recentes. A parte de baixo da página é um fragmento que se
atualiza sozinho a cada config.ATUALIZAR_MAPA_S segundos; o cache da consulta
tem o mesmo tempo, então várias abas abertas fazem uma consulta só.
"""

import datetime as dt

import pandas as pd
import pydeck as pdk
import streamlit as st

from painel import agregados, config, consultas, cores, formato, ui

# =============================================================================
# Constantes
# =============================================================================
OPCOES_HORAS = [1, 3, 6, 12, 24]
CENTRO_BRASIL = {"latitude": -13.5, "longitude": -52.5, "zoom": 3.4}
RAIO_M = 4000
LEGENDA_PROBABILIDADES = [0.0, 0.25, 0.5, 0.75, 1.0]
QTD_MAIS_PROVAVEIS = 10
ESTILO_MAPA = pdk.map_styles.CARTO_DARK   # Fundo escuro, como o tema; sem chave de API
ESTILO_DICA = {"backgroundColor": "#1a1613", "color": "#ede6da", "fontSize": "13px",
               "border": "1px solid #2b2521", "borderRadius": "6px"}
# =============================================================================


def preparar_pontos(focos: pd.DataFrame) -> pd.DataFrame:
    """Só o que o pydeck precisa, sem nulos nem datas (o pydeck serializa em JSON)."""
    probabilidade = focos["probabilidade_intenso"].astype("Float64")
    return pd.DataFrame({
        "lon": focos["lon"].astype(float),
        "lat": focos["lat"].astype(float),
        "cor": [cores.cor_probabilidade(None if pd.isna(p) else float(p)) for p in probabilidade],
        "probabilidade": [
            "sem previsão" if pd.isna(p) else formato.percentual(float(p)) for p in probabilidade
        ],
        "local": (focos["municipio"].fillna("?") + " (" + focos["estado"].fillna("?") + ")").astype(str),
        "satelite": focos["satelite"].fillna("").astype(str),
        "status": focos["status_inferencia"].fillna("sem inferência").astype(str),
        "fonte": focos["fonte_previsao"].fillna("").astype(str),
        "chegada": focos["ingerido_em"].dt.strftime("%d/%m %H:%M:%S").fillna(""),
    })


def legenda() -> None:
    itens = [
        f'<span style="background:{cores.cor_hex(cores.cor_probabilidade(p))};'
        f'width:14px;height:14px;display:inline-block;border-radius:50%;margin:0 4px 0 12px"></span>{p:.0%}'
        for p in LEGENDA_PROBABILIDADES
    ]
    cinza = cores.cor_hex(cores.cor_probabilidade(None))
    itens.append(
        f'<span style="background:{cinza};width:14px;height:14px;display:inline-block;'
        f'border-radius:50%;margin:0 4px 0 12px"></span>sem previsão'
    )
    st.markdown("Probabilidade de ser intenso: " + "".join(itens), unsafe_allow_html=True)


def metricas(totais: dict[str, int]) -> None:
    """Os números de todos os focos da janela, mesmo os que passam do limite de pontos do mapa."""
    colunas = st.columns(4)
    colunas[0].metric("Focos recebidos", formato.inteiro(totais["focos"]))
    colunas[1].metric("Com previsão", formato.percentual(totais["com_previsao"] / totais["focos"]))
    colunas[2].metric("Previstos intensos", formato.inteiro(totais["previstos_intensos"]))
    colunas[3].metric("Recuperados pela reinferência", formato.inteiro(totais["reinferencia"]))


def mapa(focos: pd.DataFrame) -> None:
    camada = pdk.Layer(
        "ScatterplotLayer",
        data=preparar_pontos(focos),
        get_position=["lon", "lat"],
        get_fill_color="cor",
        get_radius=RAIO_M,
        radius_min_pixels=2,
        radius_max_pixels=10,
        pickable=True,
    )
    dica = {
        "html": "<b>{local}</b><br/>Probabilidade: {probabilidade}<br/>"
        "Satélite: {satelite}<br/>Inferência: {status} {fonte}<br/>Chegou às {chegada} UTC",
        "style": ESTILO_DICA,
    }
    deck = pdk.Deck(
        layers=[camada], initial_view_state=pdk.ViewState(**CENTRO_BRASIL), tooltip=dica, map_style=ESTILO_MAPA
    )
    st.pydeck_chart(deck, use_container_width=True, height=560)


st.title("Focos de calor ao vivo")
st.caption(
    "Cada ponto é um foco que o Dataflow gravou na Silver, com a probabilidade de ser intenso "
    "que a API devolveu durante o streaming. Cinza: a API falhou ou recusou o foco, e ele "
    "continua na Silver esperando a reinferência."
)
horas = st.segmented_control(
    "Chegaram nas últimas", OPCOES_HORAS, default=config.HORAS_MAPA_PADRAO, format_func=lambda h: f"{h} h"
) or config.HORAS_MAPA_PADRAO
ui.rodape_dataset()


@st.fragment(run_every=config.ATUALIZAR_MAPA_S)
def painel_ao_vivo(horas: int) -> None:
    focos = ui.carregar(consultas.carregar_focos_recentes, horas)
    if focos is None:
        return
    agora = dt.datetime.now(dt.timezone.utc).strftime("%H:%M:%S")
    if focos.empty:
        st.info(
            f"Nenhum foco chegou nas últimas {horas} h. O replay está publicando e o Dataflow está ligado? "
            f"(consultado às {agora} UTC)"
        )
        return
    totais = agregados.totais_focos(focos)
    metricas(totais)
    mapa(focos)
    legenda()
    aviso_limite = (
        f" O mapa mostra os {formato.inteiro(len(focos))} mais recentes de {formato.inteiro(totais['focos'])}."
        if totais["focos"] > len(focos) else ""
    )
    st.caption(f"Atualizado às {agora} UTC, de novo a cada {config.ATUALIZAR_MAPA_S} s.{aviso_limite}")

    st.subheader("Maiores probabilidades")
    mais_provaveis = focos.nlargest(QTD_MAIS_PROVAVEIS, "probabilidade_intenso")
    st.dataframe(
        mais_provaveis[["estado", "municipio", "satelite", "bioma", "probabilidade_intenso", "frp", "data_hora_gmt"]],
        hide_index=True,
        column_config={
            "estado": "Estado",
            "municipio": "Município",
            "satelite": "Satélite",
            "bioma": "Bioma",
            "probabilidade_intenso": st.column_config.ProgressColumn(
                "Probabilidade", format="percent", min_value=0, max_value=1
            ),
            "frp": st.column_config.NumberColumn("FRP real (MW)", format="%.1f"),
            "data_hora_gmt": st.column_config.DatetimeColumn("Detecção (UTC)", format="DD/MM HH:mm"),
        },
    )


painel_ao_vivo(horas)
