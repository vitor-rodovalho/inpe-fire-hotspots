"""Cores do painel: a escala da probabilidade no mapa e as cores de status.

A probabilidade usa uma escala sequencial de amarelo claro (baixa) a vermelho
escuro (alta), interpolada entre ESCALA_PROBABILIDADE. Foco sem previsão fica
cinza: ele está na Silver, mas a API falhou e a reinferência ainda não passou,
ou a API recusou o foco.
"""

import math

# =============================================================================
# Constantes
# =============================================================================
ESCALA_PROBABILIDADE = [
    (0.0, (255, 237, 160)),
    (0.5, (253, 141, 60)),
    (1.0, (189, 0, 38)),
]
COR_SEM_PREVISAO = (150, 150, 150)
OPACIDADE = 200  # De 0 a 255; um pouco transparente, para os focos sobrepostos aparecerem

COR_STATUS = {"ok": "#1a9850", "alerta": "#f39c12", "falha": "#d73027"}
COR_STATUS_DESCONHECIDO = "#7f7f7f"
# =============================================================================


def cor_probabilidade(probabilidade: float | None) -> list[int]:
    """[r, g, b, a] para o pydeck. Nulo, NaN ou fora de 0 a 1 vira cinza."""
    if probabilidade is None or math.isnan(probabilidade) or not 0 <= probabilidade <= 1:
        return [*COR_SEM_PREVISAO, OPACIDADE]
    for (p0, cor0), (p1, cor1) in zip(ESCALA_PROBABILIDADE, ESCALA_PROBABILIDADE[1:]):
        if probabilidade <= p1:
            fracao = (probabilidade - p0) / (p1 - p0)
            return [round(a + (b - a) * fracao) for a, b in zip(cor0, cor1)] + [OPACIDADE]
    return [*ESCALA_PROBABILIDADE[-1][1], OPACIDADE]


def cor_hex(rgba: list[int]) -> str:
    """#rrggbb de uma cor [r, g, b, a], para a legenda."""
    return "#{:02x}{:02x}{:02x}".format(*rgba[:3])


def cor_status(status: str | None) -> str:
    return COR_STATUS.get(status or "", COR_STATUS_DESCONHECIDO)
