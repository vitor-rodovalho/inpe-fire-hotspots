"""Cliente mínimo da API, usado por testar_api.py, teste_carga.py e scripts/demo.py.

Só usa a biblioteca padrão (mais o gcloud, se estiver instalado), para rodar no
Cloud Shell ou em qualquer máquina sem instalar nada.

O token é procurado, nesta ordem:
  1. variável de ambiente API_TOKEN;
  2. linha API_TOKEN= do config.local.env (fora do Git);
  3. segredo SEGREDO_API_TOKEN no Secret Manager, lido pelo gcloud (para um
     colega rodar a demo sem copiar o token à mão);
  4. variável API_TOKEN do serviço no Cloud Run (como era no Trabalho 2,
     antes do Secret Manager).
"""

import json
import os
import re
import subprocess
import time
import urllib.error
import urllib.request
from pathlib import Path

# =============================================================================
# Constantes. Os valores vêm de config.env
# =============================================================================
RAIZ_REPO = Path(__file__).resolve().parents[1]
CONFIG_LOCAL = RAIZ_REPO / "config.local.env"
SERVICO = os.environ.get("CLOUD_RUN_SERVICO", "api-foco-intenso")
REGIAO = os.environ.get("REGIAO", "us-central1")
PROJECT_ID = os.environ.get("PROJECT_ID", "inpe-fire-hotspots")
SEGREDO_API_TOKEN = os.environ.get("SEGREDO_API_TOKEN", "api-foco-intenso-token")
TEMPO_LIMITE_S = 60  # Folga para um cold start
ERROS_GCLOUD = (OSError, subprocess.CalledProcessError)
# =============================================================================


def _gcloud(*argumentos: str) -> str:
    comando = ["gcloud", *argumentos, f"--project={PROJECT_ID}"]
    return subprocess.run(comando, check=True, capture_output=True, text=True, shell=os.name == "nt").stdout


def url_cloud_run() -> str:
    """URL no formato fixo do Cloud Run (serviço-número.região.run.app), a mesma do README."""
    numero = _gcloud("projects", "describe", PROJECT_ID, "--format=value(projectNumber)").strip()
    return f"https://{SERVICO}-{numero}.{REGIAO}.run.app"


def ler_token_segredo() -> str:
    try:
        return _gcloud("secrets", "versions", "access", "latest", f"--secret={SEGREDO_API_TOKEN}").strip()
    except ERROS_GCLOUD:
        return ""


def ler_token_cloud_run() -> str:
    """Token gravado como variável de ambiente do serviço (só existe nas revisões do Trabalho 2)."""
    try:
        servico = json.loads(_gcloud("run", "services", "describe", SERVICO, f"--region={REGIAO}", "--format=json"))
        variaveis = servico["spec"]["template"]["spec"]["containers"][0].get("env", [])
        return next(v["value"] for v in variaveis if v["name"] == "API_TOKEN" and "value" in v)
    except (*ERROS_GCLOUD, StopIteration, KeyError, json.JSONDecodeError):
        return ""


def ler_token() -> str:
    if os.environ.get("API_TOKEN"):
        return os.environ["API_TOKEN"]
    if CONFIG_LOCAL.exists():
        for linha in CONFIG_LOCAL.read_text(encoding="utf-8").splitlines():
            if linha.startswith("API_TOKEN=") and linha.split("=", 1)[1].strip():
                return linha.split("=", 1)[1].strip().strip('"')
    return ler_token_segredo() or ler_token_cloud_run()


def chamar_detalhado(url: str, corpo: dict | None = None, token: str | None = None) -> tuple[int, dict, float, dict]:
    """(status, corpo da resposta, milissegundos, cabeçalhos). Com corpo, faz POST.

    Os nomes dos cabeçalhos vêm em minúsculas: o HTTP/2 do Cloud Run e o
    uvicorn já mandam assim, e a busca fica igual nos dois.
    """
    cabecalhos = {"Content-Type": "application/json"}
    if token:
        cabecalhos["Authorization"] = f"Bearer {token}"
    dados = None if corpo is None else json.dumps(corpo).encode("utf-8")
    pedido = urllib.request.Request(url, data=dados, headers=cabecalhos)
    inicio = time.perf_counter()
    try:
        with urllib.request.urlopen(pedido, timeout=TEMPO_LIMITE_S) as resposta:
            status, texto, recebidos = resposta.status, resposta.read(), dict(resposta.headers)
    except urllib.error.HTTPError as erro:
        status, texto, recebidos = erro.code, erro.read(), dict(erro.headers)
    ms = (time.perf_counter() - inicio) * 1000
    try:
        conteudo = json.loads(texto or b"{}")
    except ValueError:
        # Erros do próprio Cloud Run (403, 502, 503...) vêm em HTML, não em JSON
        conteudo = {"resposta_nao_json": texto[:300].decode("utf-8", errors="replace")}
    return status, conteudo, ms, {nome.lower(): valor for nome, valor in recebidos.items()}


def chamar(url: str, corpo: dict | None = None, token: str | None = None) -> tuple[int, dict, float]:
    """(status, corpo da resposta, milissegundos). Com corpo, faz POST."""
    status, resposta, ms, _ = chamar_detalhado(url, corpo, token)
    return status, resposta, ms


def gravar_secao(arquivo: Path, nome: str, linhas: list[str], titulo: str = "# Evidências da API") -> None:
    """Troca só o trecho entre <!-- inicio:nome --> e <!-- fim:nome --> do arquivo.

    testar_api.py, teste_carga.py e latencia_producao.py gravam no mesmo
    docs/api_evidence.md, cada um na sua seção, sem apagar a dos outros. Se a
    seção ainda não existir, ela vai para o fim do arquivo.
    """
    inicio, fim = f"<!-- inicio:{nome} -->", f"<!-- fim:{nome} -->"
    bloco = "\n".join([inicio, *linhas, fim])
    texto = arquivo.read_text(encoding="utf-8") if arquivo.exists() else f"{titulo}\n"
    padrao = re.compile(re.escape(inicio) + r".*?" + re.escape(fim), re.DOTALL)
    if padrao.search(texto):
        texto = padrao.sub(lambda _: bloco, texto)
    else:
        texto = texto.rstrip("\n") + "\n\n" + bloco
    arquivo.write_text(texto.rstrip("\n") + "\n", encoding="utf-8")
