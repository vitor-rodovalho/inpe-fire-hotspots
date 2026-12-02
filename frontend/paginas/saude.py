"""Saúde do ecossistema: as verificações que a DAG focos_saude grava a cada 15 min.

Lê a vw_saude_atual (último status de cada verificação) e a vw_saude_historico
(últimas 24 h). Atualiza sozinha a cada minuto.
"""

import altair as alt
import streamlit as st

from painel import config, consultas, cores, ui

# =============================================================================
# Constantes
# =============================================================================
NOMES_VERIFICACOES = {
    "api_health": "API (/health)",
    "dataflow_estado": "Job do Dataflow",
    "pubsub_fila": "Fila do Pub/Sub",
    "silver_frescor": "Frescor da Silver",
    "taxa_falha_api": "Taxa de falha da API",
    "job_download": "Job de download",
    "job_replay": "Job de replay",
    "conciliacao_streaming": "Conciliação com o mensal",
}
ICONES_STATUS = {"ok": ":material/check_circle:", "alerta": ":material/warning:", "falha": ":material/error:"}
CARTOES_POR_LINHA = 4
# =============================================================================


def nome(verificacao: str) -> str:
    return NOMES_VERIFICACOES.get(verificacao, verificacao)


def cartoes(atual) -> None:
    linhas = [atual.iloc[i:i + CARTOES_POR_LINHA] for i in range(0, len(atual), CARTOES_POR_LINHA)]
    for linha in linhas:
        for coluna, (_, v) in zip(st.columns(CARTOES_POR_LINHA), linha.iterrows()):
            with coluna.container(border=True):
                icone = ICONES_STATUS.get(v["status"], ":material/help:")
                cor = cores.cor_status(v["status"])
                st.markdown(f"**{nome(v['verificacao'])}**")
                st.markdown(f'{icone} <span style="color:{cor};font-weight:600">{v["status"]}</span>',
                            unsafe_allow_html=True)
                st.caption(f"{v['detalhe'] or ''}" + ("" if v["valor"] is None or v["valor"] != v["valor"]
                                                     else f" ({v['valor']:g})"))
                atraso = f"há {int(v['minutos_desde'])} min"
                if v["atrasada"]:
                    st.caption(f":orange[:material/schedule: {atraso}: a DAG parou de rodar?]")
                else:
                    st.caption(atraso)


def linha_do_tempo(historico) -> alt.Chart:
    dados = historico.assign(verificacao=historico["verificacao"].map(nome))
    escala = alt.Scale(domain=list(cores.COR_STATUS), range=list(cores.COR_STATUS.values()))
    return alt.Chart(dados).mark_square(size=60).encode(
        x=alt.X("verificado_em:T", title="Verificação (UTC)"),
        y=alt.Y("verificacao:N", title=None),
        color=alt.Color("status:N", scale=escala, title=None, legend=alt.Legend(orient="top")),
        tooltip=[alt.Tooltip("verificado_em:T", format="%d/%m %H:%M"), "verificacao", "status", "valor", "detalhe"],
    )


st.title("Saúde do ecossistema")
st.caption(
    "Verificações da DAG focos_saude no Airflow, a cada 15 min: API, Dataflow, fila do Pub/Sub, "
    "frescor da Silver, taxa de falha da API e os Cloud Run Jobs. Um status que muda manda e-mail."
)
ui.rodape_dataset()


@st.fragment(run_every=config.TTL_SAUDE_S)
def saude() -> None:
    atual = ui.carregar(consultas.carregar_saude_atual)
    if atual is not None:
        if atual.empty:
            st.info("Nenhuma verificação nos últimos 7 dias. A DAG focos_saude está ligada?")
        else:
            falhas = int((atual["status"] == "falha").sum())
            if falhas:
                st.error(f"{falhas} verificação(ões) em falha agora.", icon=":material/error:")
            else:
                st.success("Todas as verificações sem falha.", icon=":material/check_circle:")
            cartoes(atual)

    st.subheader("Últimas 24 horas")
    historico = ui.carregar(consultas.carregar_saude_historico)
    if historico is not None and not historico.empty:
        st.altair_chart(linha_do_tempo(historico), use_container_width=True)


saude()
