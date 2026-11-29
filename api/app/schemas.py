"""Contrato da API: o que /predict e /predict/lote recebem e devolvem.

A entrada são as variáveis conhecidas no momento da detecção, com os nomes da
Silver. O FRP não entra, por isso a API aceita tanto um foco real quanto um
hipotético. Campos a mais (id, frp, municipio...) são ignorados, para que uma
linha da Silver possa ser enviada como está.

As faixas válidas são as mesmas do pipeline de streaming
(pipeline/focos_stream/cleaning.py). Fora delas, /predict responde 422 e
/predict/lote marca só aquele item como entrada_invalida.
"""

import datetime as dt
from typing import Any, Literal

from pydantic import BaseModel, ConfigDict, Field, field_validator

# =============================================================================
# Constantes (iguais às de pipeline/focos_stream/cleaning.py)
# =============================================================================
LAT_MIN, LAT_MAX = -34.0, 5.5
LON_MIN, LON_MAX = -74.5, -28.5
RISCO_FOGO_MIN, RISCO_FOGO_MAX = 0.0, 1.0
MARCADOR_INVALIDO_INPE = -999.0  # Valor que o INPE usa para "sem dado"
# A Silver grava o horário como "2026-10-14 18:42:00.000000 UTC"
# (FORMATO_TIMESTAMP_BQ do pipeline); o sufixo é tirado antes de ler a data
SUFIXO_UTC_SILVER = " UTC"

MAX_ITENS_LOTE = 500  # Teto de focos por requisição em /predict/lote (contrato do manifesto)

Bioma = Literal["Amazônia", "Caatinga", "Cerrado", "Mata Atlântica", "Pampa", "Pantanal"]
StatusItem = Literal["ok", "satelite_desconhecido", "entrada_invalida"]
# =============================================================================


class FocoEntrada(BaseModel):
    model_config = ConfigDict(
        extra="ignore",
        json_schema_extra={
            "examples": [
                {
                    "satelite": "NOAA-20",
                    "data_hora_gmt": "2026-10-14T18:42:00Z",
                    "lat": -9.51,
                    "lon": -56.20,
                    "bioma": "Amazônia",
                    "numero_dias_sem_chuva": 21,
                    "precipitacao": 0.0,
                    "risco_fogo": 0.97,
                }
            ]
        },
    )

    satelite: str = Field(min_length=1, description="Nome como aparece no CSV do INPE")
    data_hora_gmt: dt.datetime = Field(description="Horário da detecção; sem fuso, é lido como GMT")
    lat: float = Field(ge=LAT_MIN, le=LAT_MAX)
    lon: float = Field(ge=LON_MIN, le=LON_MAX)
    # Pode faltar: o modelo trata o nulo como uma categoria própria (_null_filler)
    bioma: Bioma | None = None
    # Clima no ponto: podem faltar (o INPE manda -999 ou vazio), e aí viram nulo
    numero_dias_sem_chuva: float | None = Field(default=None, ge=0)
    precipitacao: float | None = Field(default=None, ge=0)
    risco_fogo: float | None = Field(default=None, ge=RISCO_FOGO_MIN, le=RISCO_FOGO_MAX)

    @field_validator("satelite", mode="before")
    @classmethod
    def _aparar_satelite(cls, valor):
        return valor.strip() if isinstance(valor, str) else valor

    @field_validator("bioma", mode="before")
    @classmethod
    def _bioma_vazio_vira_nulo(cls, valor):
        if isinstance(valor, str):
            return valor.strip() or None
        return valor

    @field_validator("numero_dias_sem_chuva", "precipitacao", "risco_fogo", mode="before")
    @classmethod
    def _invalido_vira_nulo(cls, valor):
        """Mesma regra da Silver: vazio e -999 viram nulo."""
        if valor is None or (isinstance(valor, str) and not valor.strip()):
            return None
        try:
            if float(valor) == MARCADOR_INVALIDO_INPE:
                return None
        except (TypeError, ValueError):
            pass  # O Pydantic recusa o valor com a mensagem padrão
        return valor

    @field_validator("data_hora_gmt", mode="before")
    @classmethod
    def _tirar_sufixo_utc(cls, valor):
        """Aceita o horário como a Silver grava ("... UTC"), lido como GMT."""
        if isinstance(valor, str) and valor.rstrip().endswith(SUFIXO_UTC_SILVER):
            return valor.rstrip().removesuffix(SUFIXO_UTC_SILVER)
        return valor

    @field_validator("data_hora_gmt")
    @classmethod
    def _para_utc(cls, valor: dt.datetime) -> dt.datetime:
        if valor.tzinfo is None:
            return valor.replace(tzinfo=dt.timezone.utc)
        return valor.astimezone(dt.timezone.utc)


class Previsao(BaseModel):
    probabilidade_intenso: float = Field(ge=0, le=1)
    intenso: bool
    versao_modelo: str


class PedidoLote(BaseModel):
    """Corpo de POST /predict/lote.

    Os itens chegam como objetos sem validação de propósito: cada um é
    conferido sozinho, para que um item ruim vire status no próprio item e não
    derrube o lote. O lote inteiro só é recusado (422) quando o corpo está
    malformado: sem "focos", não é lista, lista vazia, mais de MAX_ITENS_LOTE
    itens ou item que não é objeto.
    """

    model_config = ConfigDict(
        json_schema_extra={
            "examples": [
                {
                    "focos": [
                        {
                            "id": "462370da-1a75-3870-bab6-b6ec778974a0",
                            "satelite": "GOES-19",
                            "data_hora_gmt": "2026-10-14T18:40:00Z",
                            "lat": -2.97,
                            "lon": -51.05,
                            "bioma": "Amazônia",
                            "numero_dias_sem_chuva": 5,
                            "precipitacao": 0.0,
                            "risco_fogo": 1.0,
                        },
                        {
                            "id": "abc",
                            "satelite": "SATELITE-X",
                            "data_hora_gmt": "2026-10-14T18:40:00Z",
                            "lat": -9.5,
                            "lon": -56.2,
                        },  # fmt: skip
                    ]
                }
            ]
        }
    )

    focos: list[dict[str, Any]] = Field(
        min_length=1,
        max_length=MAX_ITENS_LOTE,
        description=f"De 1 a {MAX_ITENS_LOTE} focos, cada um com o 'id' e a entrada de /predict",
    )


class ItemPrevisao(BaseModel):
    """Resultado de um item do lote, na mesma posição em que ele foi enviado."""

    id: str | None
    status: StatusItem
    probabilidade_intenso: float | None = Field(default=None, ge=0, le=1)
    intenso: bool | None = None
    erro: str | None = None  # Motivo, quando status não é "ok"


class RespostaLote(BaseModel):
    versao_modelo: str
    itens: list[ItemPrevisao]


class Saude(BaseModel):
    status: Literal["ok"]
    versao_modelo: str
