"""Rotas da API.

  GET  /health        Confirma que o modelo está carregado (usado para aquecer o serviço)
  POST /predict       Recebe um foco, real ou hipotético, e devolve a probabilidade
  POST /predict/lote  Recebe até 500 focos com id e devolve um resultado por foco,
                      na mesma ordem. Um foco ruim não derruba o lote. É a rota
                      que o Dataflow usa
  As duas rotas POST exigem o token fixo (app/auth.py).

O modelo é carregado uma vez, quando o contêiner sobe. Se o pacote não puder
ser lido, a API nem chega a responder, e o erro aparece no log do Cloud Run.

Cada requisição gera uma linha de log em JSON (app/registro.py) com a rota, o
status e o tempo; no lote, também o tamanho e a contagem por status.

Executar local: uvicorn app.main:app --reload (dentro de api/)
"""

import logging
import time
from contextlib import asynccontextmanager
from typing import Any

from fastapi import Depends, FastAPI, HTTPException, Request
from pydantic import ValidationError

from . import config, registro
from .auth import exigir_token
from .features import preparar_variaveis
from .modelo import Modelo
from .schemas import FocoEntrada, ItemPrevisao, PedidoLote, Previsao, RespostaLote, Saude

# =============================================================================
# Constantes
# =============================================================================
CABECALHO_TEMPO = "X-Tempo-Processamento-Ms"
CASAS_DECIMAIS = 4  # A paridade com o BigQuery é conferida até a 4ª casa
CAMPO_ID = "id"
# =============================================================================

registro.configurar()
log = logging.getLogger("api")


@asynccontextmanager
async def ciclo_de_vida(app: FastAPI):
    app.state.modelo = Modelo.carregar(config.MODELO_URI)
    if not config.API_TOKEN:
        log.warning("API_TOKEN vazio: /predict e /predict/lote estão sem autenticação")
    yield


app = FastAPI(
    title="API foco intenso",
    description="Probabilidade de um foco de calor do INPE ser intenso (FRP acima do limiar da sua órbita).",
    lifespan=ciclo_de_vida,
)


@app.middleware("http")
async def medir_tempo(request: Request, call_next):
    """Mede o tempo dentro da API, devolve no cabeçalho e registra uma linha de log."""
    inicio = time.perf_counter()
    resposta = await call_next(request)
    tempo_ms = (time.perf_counter() - inicio) * 1000
    resposta.headers[CABECALHO_TEMPO] = f"{tempo_ms:.1f}"
    # A rota de lote deixa em request.state o tamanho e a contagem por status
    detalhes = getattr(request.state, "detalhes_log", {})
    log.info(
        "%s %s %s",
        request.method,
        request.url.path,
        resposta.status_code,
        extra={
            "rota": request.url.path,
            "metodo": request.method,
            "status": resposta.status_code,
            "tempo_ms": round(tempo_ms, 1),
            **detalhes,
        },
    )
    return resposta


@app.get("/health", response_model=Saude)
def health(request: Request) -> Saude:
    return Saude(status="ok", versao_modelo=request.app.state.modelo.versao)


@app.post("/predict", response_model=Previsao, dependencies=[Depends(exigir_token)])
def predict(foco: FocoEntrada, request: Request) -> Previsao:
    modelo: Modelo = request.app.state.modelo

    tipo_orbita = modelo.tipo_orbita(foco.satelite)
    if tipo_orbita is None:
        # Mesmo formato dos erros 422 do FastAPI, para o cliente tratar tudo igual
        raise HTTPException(
            status_code=422,
            detail=[
                {
                    "type": "satelite_desconhecido",
                    "loc": ["body", "satelite"],
                    "msg": f"Satélite fora da tabela satelites: {foco.satelite}",
                    "input": foco.satelite,
                }
            ],
        )

    probabilidade = modelo.probabilidade(preparar_variaveis(foco, tipo_orbita))
    return Previsao(
        probabilidade_intenso=round(probabilidade, CASAS_DECIMAIS),
        intenso=probabilidade >= modelo.limiar_decisao,
        versao_modelo=modelo.versao,
    )


def _resumir_erro(erro: ValidationError) -> str:
    """'lat: Input should be less than or equal to 5.5; ...', curto o bastante para a Silver."""
    return "; ".join(f"{'.'.join(map(str, e['loc'])) or 'foco'}: {e['msg']}" for e in erro.errors())


def _avaliar_item(bruto: dict[str, Any], modelo: Modelo) -> tuple[ItemPrevisao, dict[str, Any] | None]:
    """Confere um item e devolve (resultado parcial, variáveis do modelo ou None).

    Só os itens com status "ok" trazem as variáveis; a probabilidade deles é
    preenchida depois, numa única chamada ao modelo para o lote todo.
    """
    id_foco = bruto.get(CAMPO_ID)
    id_foco = None if id_foco is None else str(id_foco)
    if not id_foco:
        return ItemPrevisao(id=None, status="entrada_invalida", erro="Item sem 'id'"), None
    try:
        foco = FocoEntrada.model_validate(bruto)
    except ValidationError as erro:
        return ItemPrevisao(id=id_foco, status="entrada_invalida", erro=_resumir_erro(erro)), None
    tipo_orbita = modelo.tipo_orbita(foco.satelite)
    if tipo_orbita is None:
        erro = f"Satélite fora da tabela satelites: {foco.satelite}"
        return ItemPrevisao(id=id_foco, status="satelite_desconhecido", erro=erro), None
    return ItemPrevisao(id=id_foco, status="ok"), preparar_variaveis(foco, tipo_orbita)


@app.post("/predict/lote", response_model=RespostaLote, dependencies=[Depends(exigir_token)])
def predict_lote(pedido: PedidoLote, request: Request) -> RespostaLote:
    modelo: Modelo = request.app.state.modelo

    avaliados = [_avaliar_item(bruto, modelo) for bruto in pedido.focos]
    validos = [(item, variaveis) for item, variaveis in avaliados if variaveis is not None]
    probabilidades = modelo.probabilidades([variaveis for _, variaveis in validos])
    for (item, _), probabilidade in zip(validos, probabilidades):
        item.probabilidade_intenso = round(float(probabilidade), CASAS_DECIMAIS)
        item.intenso = bool(probabilidade >= modelo.limiar_decisao)

    itens = [item for item, _ in avaliados]
    request.state.detalhes_log = {
        "tamanho_lote": len(itens),
        "itens_ok": len(validos),
        "itens_satelite_desconhecido": sum(item.status == "satelite_desconhecido" for item in itens),
        "itens_entrada_invalida": sum(item.status == "entrada_invalida" for item in itens),
        "versao_modelo": modelo.versao,
    }
    return RespostaLote(versao_modelo=modelo.versao, itens=itens)
