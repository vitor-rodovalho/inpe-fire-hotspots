"""Números no formato brasileiro (1.234,5 e 12,3%), para as métricas do painel.

O Streamlit e o Python formatam no padrão americano; trocar ponto e vírgula
aqui, num lugar só, mantém todas as páginas iguais.
"""


def _trocar_separadores(texto: str) -> str:
    return texto.replace(",", "_").replace(".", ",").replace("_", ".")


def inteiro(valor: float) -> str:
    """1234567 -> '1.234.567'."""
    return _trocar_separadores(f"{int(valor):,}")


def decimal(valor: float | None, casas: int = 3) -> str:
    """0.1234 -> '0,123'. Nulo vira '-'."""
    return "-" if valor is None else _trocar_separadores(f"{valor:,.{casas}f}")


def percentual(valor: float | None, casas: int = 1) -> str:
    """0.979 -> '97,9%'. Nulo vira '-'."""
    return "-" if valor is None else _trocar_separadores(f"{valor:.{casas}%}")
