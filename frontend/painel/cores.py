"""Cores do painel: a escala da probabilidade no mapa e as cores de status.

A probabilidade usa uma escala de "fogo" sobre o mapa escuro, na identidade dos
slides: ferrugem (baixa), o laranja #ff6a2a (meio) e dourado claro (alta), que
é o que mais brilha. Foco sem previsão fica num cinza frio, fora da escala
quente: ele está na Silver, mas a API falhou e a reinferência ainda não passou,
ou a API recusou o foco.
"""

import math

# =============================================================================
# Constantes
# =============================================================================
ESCALA_PROBABILIDADE = [
    (0.0, (150, 84, 52)),
    (0.5, (255, 106, 42)),
    (1.0, (255, 226, 160)),
]
COR_SEM_PREVISAO = (120, 136, 152)
OPACIDADE = 210  # De 0 a 255; um pouco transparente, para os focos sobrepostos aparecerem

COR_STATUS = {"ok": "#8cc084", "alerta": "#f2b544", "falha": "#ff5247"}
COR_STATUS_DESCONHECIDO = "#847b72"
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
