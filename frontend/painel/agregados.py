"""Contas feitas no painel sobre o que as views devolvem (sem BigQuery, testadas em tests/).

Somar janelas por estado e juntar as horas do monitoramento num total pedem
cuidado com médias: uma média de médias daria o mesmo peso a uma janela (ou
hora) com 1 foco e a outra com mil. Por isso as duas funções refazem as contas
a partir das contagens.
"""

import pandas as pd

# =============================================================================
# Constantes
# =============================================================================
COLUNAS_SOMA_JANELA = [
    "qtd_focos", "qtd_com_previsao", "qtd_previstos_intensos",
    "qtd_com_frp", "qtd_intensos_reais", "qtd_previstos_intensos_avaliacao",
]
# Totais da janela que consultas.sql_focos_recentes repete em cada linha
COLUNAS_TOTAIS_FOCOS = {
    "focos": "total_focos",
    "com_previsao": "total_com_previsao",
    "previstos_intensos": "total_previstos_intensos",
    "reinferencia": "total_reinferencia",
}
# =============================================================================


def totais_focos(focos: pd.DataFrame) -> dict[str, int]:
    """Os totais de todos os focos da janela do mapa, e não só dos que vieram para o mapa.

    A consulta traz no máximo config.LIMITE_PONTOS_MAPA linhas; contar as linhas
    daria o teto, e não quantos focos chegaram.
    """
    if focos.empty:
        return dict.fromkeys(COLUNAS_TOTAIS_FOCOS, 0)
    primeira = focos.iloc[0]
    return {chave: int(primeira[coluna]) for chave, coluna in COLUNAS_TOTAIS_FOCOS.items()}


def por_estado(janelas: pd.DataFrame) -> pd.DataFrame:
    """Soma as janelas da vw_previsoes_janela por estado, do estado com mais focos ao com menos.

    A probabilidade média é ponderada pelos focos com previsão de cada janela.
    """
    janelas = janelas.assign(
        soma_prob=janelas["prob_media"].astype(float).fillna(0) * janelas["qtd_com_previsao"]
    )
    estados = janelas.groupby("estado", as_index=False)[[*COLUNAS_SOMA_JANELA, "soma_prob"]].sum()
    com_previsao = estados["qtd_com_previsao"].where(estados["qtd_com_previsao"] > 0)
    estados["prob_media"] = estados["soma_prob"] / com_previsao
    return estados.drop(columns="soma_prob").sort_values("qtd_focos", ascending=False, ignore_index=True)


def totais_monitoramento(monitoramento: pd.DataFrame) -> dict[str, float | None]:
    """Acurácia, precisão e recall do período inteiro, a partir das horas da vw_monitoramento.

    Acertos de intensos de cada hora = precisão x previstos intensos (a precisão
    é nula numa hora sem previsto intenso, e aí os acertos são zero).
    """
    focos = monitoramento["qtd_focos"].sum()
    previstos = monitoramento["qtd_previstos_intensos"].sum()
    intensos = monitoramento["qtd_intensos"].sum()
    acertos_intensos = (
        monitoramento["precisao"].astype(float).fillna(0) * monitoramento["qtd_previstos_intensos"]
    ).sum()
    acertos = (monitoramento["acuracia"].astype(float) * monitoramento["qtd_focos"]).sum()
    return {
        "acuracia": float(acertos / focos) if focos else None,
        "precisao": float(acertos_intensos / previstos) if previstos else None,
        "recall": float(acertos_intensos / intensos) if intensos else None,
    }
