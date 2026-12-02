"""Configuração do painel, lida de variáveis de ambiente.

No Cloud Run, as variáveis são definidas pelo frontend/deploy.sh a partir do
config.env, e o token da API vem do Secret Manager (--set-secrets). Na máquina,
o frontend/run_local.sh carrega o config.env e o config.local.env antes de subir
o Streamlit. Os padrões abaixo são os do config.env, para os testes rodarem sem
nada carregado.
"""

import os

# =============================================================================
# Constantes
# =============================================================================
PROJECT_ID = os.environ.get("PROJECT_ID", "inpe-fire-hotspots")
REGIAO = os.environ.get("REGIAO", "us-central1")
# Dataset que o painel lê. O run_local.sh troca por DATASET_TESTE (focos_teste)
# quando ele está definido, como o sql/run_sql.sh faz
DATASET = os.environ.get("DATASET", "focos")
DATA_CORTE = os.environ.get("DATA_CORTE", "2026-10-01")

# API do simulador. Vazia: a página do simulador avisa que não está configurada
API_URL = os.environ.get("API_URL", "").rstrip("/")
API_TOKEN = os.environ.get("API_TOKEN", "")
API_TIMEOUT_S = float(os.environ.get("API_TIMEOUT_S", "10"))
API_TENTATIVAS = int(os.environ.get("API_TENTATIVAS", "3"))
# Folga para o cold start: com 0 instâncias mínimas, a 1ª chamada acorda a API
API_TIMEOUT_PRIMEIRA_S = 30

# Teto de bytes por consulta: uma consulta que fuja do filtro de partição falha
# em vez de ler a tabela inteira. 1 GB cobre com folga as views (centenas de MB
# com o volume do Trabalho 2)
LIMITE_BYTES_CONSULTA = 1_000_000_000

# Cache das consultas (segundos). O mapa acompanha o replay; o resto muda devagar
TTL_MAPA_S = 30
TTL_AGREGADOS_S = 300
TTL_SAUDE_S = 60

# Mapa
ATUALIZAR_MAPA_S = 30          # Intervalo de atualização automática da página do mapa
HORAS_MAPA_PADRAO = 6          # A vw_painel_focos_recentes guarda 24 h; o painel mostra menos
LIMITE_PONTOS_MAPA = 60_000    # Um dia inteiro de replay cabe; acima disso, os mais recentes

# Métricas do mês de teste (set/2026), limiar 0,5, para comparar com o streaming
# (docs/model_metrics.md)
REFERENCIA_TESTE = {"acuracia": 0.650, "precisao": 0.183, "recall": 0.649}

# Entradas do simulador: satélites da tabela satelites e biomas aceitos pela API
# (api/app/schemas.py). Um satélite fora da lista recebe 422 da API
SATELITES = [
    "AQUA_M-M", "AQUA_M-T", "GOES-19", "METOP-B", "METOP-C", "MSG-03",
    "NOAA-20", "NOAA-21", "NPP-375", "NPP-375D", "TERRA_M-M", "TERRA_M-T",
]
BIOMAS = ["Amazônia", "Caatinga", "Cerrado", "Mata Atlântica", "Pampa", "Pantanal"]
# =============================================================================


def tabela(nome: str) -> str:
    """Nome completo de uma view, entre crases, pronto para o SQL."""
    return f"`{PROJECT_ID}.{DATASET}.{nome}`"
