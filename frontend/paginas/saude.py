"""Saúde do ecossistema: as verificações que a DAG focos_saude grava a cada 15 min.

Lê a vw_saude_atual (último status de cada verificação) e a vw_saude_historico
(últimas 24 h). Atualiza sozinha a cada minuto.
"""

import altair as alt
import pandas as pd
import streamlit as st

from painel import config, consultas, cores, ui, verificacoes

# =============================================================================
# Constantes
# =============================================================================
ICONES_STATUS = {"ok": ":material/check_circle:", "alerta": ":material/warning:", "falha": ":material/error:"}
CARTOES_POR_LINHA = 4
# =============================================================================


def cartoes(atual) -> None:
    linhas = [atual.iloc[i:i + CARTOES_POR_LINHA] for i in range(0, len(atual), CARTOES_POR_LINHA)]
    for linha in linhas:
        for coluna, (_, v) in zip(st.columns(CARTOES_POR_LINHA), linha.iterrows()):
            with coluna.container(border=True):
                icone = ICONES_STATUS.get(v["status"], ":material/help:")
                cor = cores.cor_status(v["status"])
                st.markdown(f"**{verificacoes.nome(v['verificacao'])}**")
                st.markdown(f'{icone} <span style="color:{cor};font-weight:600">{v["status"]}</span>',
                            unsafe_allow_html=True)
                medida = verificacoes.valor_legivel(v["verificacao"], v["valor"])
                if medida:
                    st.markdown(medida)
                st.caption(verificacoes.detalhe_legivel(v["verificacao"], v["detalhe"]))
                atraso = f"há {int(v['minutos_desde'])} min"
                if v["atrasada"]:
                    st.caption(f":orange[:material/schedule: {atraso}: a DAG parou de rodar?]")
                else:
                    st.caption(atraso)


def conciliacao(atual) -> None:
    """Os dias da última conciliacao_streaming (focos no arquivo mensal e no streaming)."""
    linha = atual[atual["verificacao"] == "conciliacao_streaming"]
    dias = verificacoes.dias_conciliacao(linha["detalhe"].iloc[0]) if len(linha) else []
    if not dias:
        return
    with st.expander(f"Conciliação com o arquivo mensal: {len(dias)} dia(s)"):
        tabela = pd.DataFrame(dias).rename(columns={
            "dia": "Dia", "oficial": "Focos no arquivo mensal", "streaming": "Focos no streaming",
            "cobertura": "Cobertura",
        })
        st.dataframe(
            tabela, hide_index=True,
            column_config={"Cobertura": st.column_config.NumberColumn(format="percent")},
        )


def linha_do_tempo(historico) -> alt.Chart:
    dados = historico.assign(
        medida=[verificacoes.valor_legivel(c, v) or "" for c, v in zip(historico["verificacao"], historico["valor"])],
        verificacao=historico["verificacao"].map(verificacoes.nome),
    )
    escala = alt.Scale(domain=list(cores.COR_STATUS), range=list(cores.COR_STATUS.values()))
    return alt.Chart(dados).mark_square(size=60).encode(
        x=alt.X("verificado_em:T", title="Verificação (UTC)"),
        y=alt.Y("verificacao:N", title=None),
        color=alt.Color("status:N", scale=escala, title=None, legend=alt.Legend(orient="top")),
        tooltip=[alt.Tooltip("verificado_em:T", format="%d/%m %H:%M"), "verificacao", "status", "medida", "detalhe"],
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
            conciliacao(atual)

    st.subheader("Últimas 24 horas")
    historico = ui.carregar(consultas.carregar_saude_historico)
    if historico is not None and not historico.empty:
        st.altair_chart(linha_do_tempo(historico), use_container_width=True)


saude()
