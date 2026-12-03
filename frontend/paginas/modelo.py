"""O modelo em produção: acertos da previsão da API e desempenho da inferência.

Lê a vw_monitoramento (por hora de ingestão, só focos com FRP) e a
vw_desempenho_inferencia (por minuto de inferência). As linhas tracejadas são
as métricas do mês de teste (set/2026), com o mesmo limiar de 0,5.
"""

import altair as alt
import pandas as pd
import streamlit as st

from painel import agregados, config, consultas, formato, ui

# =============================================================================
# Constantes
# =============================================================================
NOMES_METRICAS = {"acuracia": "Acurácia", "precisao": "Precisão", "recall": "Recall"}
OPCOES_HORAS_DESEMPENHO = [1, 6, 24]
# =============================================================================


def grafico_metricas(monitoramento: pd.DataFrame) -> alt.LayerChart:
    longo = monitoramento.melt(
        id_vars="hora_ingestao", value_vars=list(NOMES_METRICAS), var_name="metrica", value_name="valor"
    ).replace({"metrica": NOMES_METRICAS})
    referencia = pd.DataFrame(
        [{"metrica": NOMES_METRICAS[m], "valor": v} for m, v in config.REFERENCIA_TESTE.items()]
    )
    cor = alt.Color("metrica:N", title=None, legend=alt.Legend(orient="top"))
    linhas = alt.Chart(longo).mark_line(point=True).encode(
        x=alt.X("hora_ingestao:T", title="Hora de ingestão (UTC)"),
        y=alt.Y("valor:Q", title=None, axis=alt.Axis(format="%"), scale=alt.Scale(domain=[0, 1])),
        color=cor,
        tooltip=[alt.Tooltip("hora_ingestao:T", format="%d/%m %H:00"), "metrica", alt.Tooltip("valor:Q", format=".3f")],
    )
    tracejadas = alt.Chart(referencia).mark_rule(strokeDash=[6, 4]).encode(y="valor:Q", color=cor)
    return linhas + tracejadas


st.title("Modelo em produção")
ui.rodape_dataset()

st.subheader("Acertos da previsão da API")
st.caption(
    "Por hora de chegada na Silver, só nos focos com FRP medido. Tracejado: o mês de teste (set/2026). "
    "A probabilidade não é calibrada, então a precisão baixa é esperada (veja docs/model_results.md)."
)
monitoramento = ui.carregar(consultas.carregar_monitoramento)
if monitoramento is not None and not monitoramento.empty:
    resumo = agregados.totais_monitoramento(monitoramento)
    colunas = st.columns(4)
    for coluna, (chave, nome) in zip(colunas, NOMES_METRICAS.items()):
        valor, referencia = resumo[chave], config.REFERENCIA_TESTE[chave]
        coluna.metric(
            nome, formato.decimal(valor),
            None if valor is None else f"{valor - referencia:+.3f} vs. teste".replace(".", ","),
            delta_color="off",
        )
    colunas[3].metric("Focos avaliados", formato.inteiro(monitoramento["qtd_focos"].sum()))
    st.altair_chart(grafico_metricas(monitoramento), use_container_width=True)
elif monitoramento is not None:
    st.info("Ainda não há focos com previsão e FRP no streaming.")

st.subheader("Desempenho da inferência no streaming")
horas = st.segmented_control(
    "Últimas", OPCOES_HORAS_DESEMPENHO, default=6, format_func=lambda h: f"{h} h"
) or 6
desempenho = ui.carregar(consultas.carregar_desempenho, horas)
if desempenho is not None and not desempenho.empty:
    total_focos = desempenho["qtd_focos"].sum()
    colunas = st.columns(4)
    colunas[0].metric("Focos inferidos", formato.inteiro(total_focos))
    colunas[1].metric("Falha da API", formato.percentual(desempenho["qtd_falha_api"].sum() / total_focos, 2))
    colunas[2].metric(
        "Ponta a ponta p50", f"{formato.decimal(desempenho['latencia_ponta_s_p50'].median(), 1)} s",
        help="Mediana, entre os minutos, do p50 de cada minuto",
    )
    colunas[3].metric(
        "API por lote p50", f"{formato.inteiro(desempenho['latencia_api_ms_p50'].median())} ms",
        help="Mediana, entre os minutos, do p50 de cada minuto",
    )
    st.caption("Latência ponta a ponta: da publicação no Pub/Sub até a resposta da API chegar ao Dataflow.")
    st.line_chart(
        desempenho.rename(columns={"latencia_ponta_s_p50": "p50", "latencia_ponta_s_p95": "p95"}),
        x="minuto", y=["p50", "p95"], x_label="Minuto (UTC)", y_label="Ponta a ponta (s)",
    )
    st.bar_chart(
        desempenho.assign(taxa=desempenho["taxa_falha_api"].astype(float) * 100),
        x="minuto", y="taxa", x_label="Minuto (UTC)", y_label="Focos com falha_api (%)",
    )
elif desempenho is not None:
    st.info(f"Nenhum foco passou pelo passo Inferir nas últimas {horas} h.")
