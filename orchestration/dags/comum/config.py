"""Constantes do projeto, lidas do config.env do repositório.

O config.env é a fonte única dos nomes, a mesma dos scripts .sh e do código
das outras frentes. As DAGs não usam Airflow Variables: mudar uma constante é
um commit e um git pull na VM. Segredos não passam por aqui (segredos.py).

O arquivo é lido como o bash lê com "set -a; source config.env": comentários
no fim da linha, aspas e ${OUTRA_VARIAVEL} (BUCKET=${PROJECT_ID}-data).

Este módulo não importa o Airflow, para os testes rodarem em qualquer Python.
"""

import datetime as dt
import os
import re
from functools import lru_cache
from pathlib import Path

# =============================================================================
# Constantes
# =============================================================================
# No contêiner, FOCOS_REPO aponta para o repositório montado (docker-compose.yaml);
# fora dele, a raiz é três pastas acima desta (orchestration/dags/comum)
PASTA_REPO = Path(os.environ.get("FOCOS_REPO", Path(__file__).resolve().parents[3]))
ARQUIVO_CONFIG = "config.env"
DATASET_TESTE = "focos_teste"  # Modo teste do run_sql.sh (não é constante do config.env)
ARQUIVO_MANIFESTO = "arquivos.csv"  # Nome fixo em ingestion/download_inpe.py
PADRAO_DIARIO = "focos_diario_br_{periodo}.csv"  # ingestion/common.py (AAAAMMDD)
PADRAO_MENSAL = "focos_mensal_br_{periodo}.csv"  # ingestion/common.py (AAAAMM)

_LINHA = re.compile(r"^\s*([A-Za-z_][A-Za-z0-9_]*)=(.*)$")
_REFERENCIA = re.compile(r"\$\{([A-Za-z_][A-Za-z0-9_]*)\}")
# =============================================================================


def _valor_bruto(resto: str) -> tuple[str, bool]:
    """Valor da linha sem aspas e sem comentário; o booleano diz se expande ${...}."""
    resto = resto.strip()
    if resto[:1] in ('"', "'"):
        aspa = resto[0]
        fim = resto.find(aspa, 1)
        valor = resto[1:fim] if fim != -1 else resto[1:]
        return valor, aspa == '"'  # Aspas simples não expandem, como no bash
    # Sem aspas, um "#" depois de espaço começa um comentário
    comentario = re.search(r"\s#", resto)
    if comentario:
        resto = resto[: comentario.start()]
    return resto.strip(), True


def ler_arquivo(caminho: Path) -> dict[str, str]:
    """Lê um arquivo no formato do config.env e devolve as variáveis, já expandidas."""
    valores: dict[str, str] = {}
    for linha in Path(caminho).read_text(encoding="utf-8").splitlines():
        if not linha.strip() or linha.lstrip().startswith("#"):
            continue
        casou = _LINHA.match(linha)
        if not casou:
            continue
        nome, resto = casou.groups()
        valor, expande = _valor_bruto(resto)
        if expande:
            valor = _REFERENCIA.sub(lambda m: valores.get(m.group(1), os.environ.get(m.group(1), "")), valor)
        valores[nome] = valor
    return valores


@lru_cache(maxsize=1)
def tudo() -> dict[str, str]:
    """Todas as constantes do config.env do repositório (lido uma vez por processo)."""
    return ler_arquivo(PASTA_REPO / ARQUIVO_CONFIG)


def valor(nome: str) -> str:
    """Uma constante; erro claro se ela não existe no config.env."""
    try:
        return tudo()[nome]
    except KeyError:
        raise KeyError(f"{nome} não está no {ARQUIVO_CONFIG} ({PASTA_REPO / ARQUIVO_CONFIG})") from None


def inteiro(nome: str) -> int:
    return int(valor(nome))


def decimal(nome: str) -> float:
    return float(valor(nome))


# --- Nomes derivados (os mesmos do infra/common.sh) ---------------------------


def email_conta(nome_constante: str) -> str:
    """'SA_DATAFLOW' -> sa-dataflow-focos@<projeto>.iam.gserviceaccount.com"""
    return f"{valor(nome_constante)}@{valor('PROJECT_ID')}.iam.gserviceaccount.com"


def dataset(teste: bool = False) -> str:
    return DATASET_TESTE if teste else valor("DATASET")


def separar_gcs(uri: str) -> tuple[str, str]:
    """'gs://bucket/pasta/arquivo' -> ('bucket', 'pasta/arquivo')"""
    if not uri.startswith("gs://"):
        raise ValueError(f"Não é um caminho gs://: {uri}")
    bucket, _, objeto = uri[len("gs://") :].partition("/")
    return bucket, objeto


def objeto_diario(dia: dt.date) -> str:
    """Caminho do CSV diário no bucket, como o download_inpe.py grava."""
    return f"{valor('PASTA_RAW_DIARIO')}/{PADRAO_DIARIO.format(periodo=dia.strftime('%Y%m%d'))}"


def objeto_mensal(mes: dt.date) -> str:
    """Caminho do CSV mensal no bucket, como o download_inpe.py grava."""
    return f"{valor('PASTA_RAW_MENSAL')}/{PADRAO_MENSAL.format(periodo=mes.strftime('%Y%m'))}"


def objeto_manifesto() -> str:
    return f"{valor('PASTA_MANIFESTO')}/{ARQUIVO_MANIFESTO}"


def corpo_flex_template(api_url: str) -> dict:
    """Pedido de lançamento do Flex Template, o mesmo do pipeline/template_run.sh.

    Os parâmetros têm os nomes de pipeline/metadata.json (com "_"): o Dataflow
    confere o pedido contra esse arquivo e recusa nome desconhecido. Por isso
    "referencias" não vai (no Dataflow, as referências vêm sempre do
    BigQuery). O contrato está em docs/contracts.md (seção Flex Template).
    O token da API nunca vai como parâmetro: o worker lê o segredo
    SEGREDO_API_TOKEN com a própria conta.
    """
    bucket = valor("BUCKET")
    return {
        "launchParameter": {
            "jobName": valor("DATAFLOW_JOB"),
            "containerSpecGcsPath": valor("DATAFLOW_TEMPLATE"),
            "parameters": {
                "projeto": valor("PROJECT_ID"),
                "dataset": valor("DATASET"),
                "assinatura": valor("ASSINATURA"),
                "api_url": api_url,
                "api_segredo": valor("SEGREDO_API_TOKEN"),
                "api_tamanho_lote": valor("API_TAMANHO_LOTE"),
                "api_espera_lote_s": valor("API_ESPERA_LOTE_S"),
                "api_timeout_s": valor("API_TIMEOUT_S"),
                "api_tentativas": valor("API_TENTATIVAS"),
            },
            "environment": {
                "serviceAccountEmail": email_conta("SA_DATAFLOW"),
                "machineType": valor("DATAFLOW_MAQUINA"),
                "numWorkers": 1,
                "maxWorkers": inteiro("DATAFLOW_MAX_WORKERS"),
                "diskSizeGb": inteiro("DATAFLOW_DISCO_GB"),
                "tempLocation": f"gs://{bucket}/{valor('PASTA_DATAFLOW_TMP')}",
                "stagingLocation": f"gs://{bucket}/{valor('PASTA_DATAFLOW_STAGING')}",
                "enableStreamingEngine": True,
            },
        }
    }
