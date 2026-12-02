"""Leitura dos .sql do repositório para as DAGs, com as regras do sql/run_sql.sh.

Por que não entregar o arquivo direto ao operador: os .sql usam marcadores
como {{DATASET}}, e o Airflow trata {{ }} como template Jinja. Um marcador
que o Jinja não conhece vira texto vazio, sem erro nenhum. Aqui os marcadores
são trocados em Python, antes, e sobrar algum {{...}} é erro.

Valores que só existem na hora da execução (dia, mês, lista de dias) não são
marcadores: vão como parâmetros de consulta do BigQuery (@dia), que também
funcionam com "bq query --parameter".

Este módulo não importa o Airflow.
"""

import re

from comum import config

# =============================================================================
# Constantes
# =============================================================================
# Os mesmos marcadores do sql/run_sql.sh, com o mesmo significado
MARCADORES = ("PROJECT_ID", "DATASET", "DATASET_ORIGEM", "BUCKET", "DATA_CORTE", "PASTA_RAW_MENSAL", "PASTA_MANIFESTO")
_SOBRA = re.compile(r"\{\{\s*([A-Za-z0-9_]*)\s*\}\}")
# =============================================================================


class MarcadorDesconhecido(ValueError):
    """Sobrou um {{...}} que o run_sql.sh também não trocaria."""


def valores_marcadores(teste: bool = False, constantes: dict[str, str] | None = None) -> dict[str, str]:
    """Valor de cada marcador. teste=True faz o mesmo que DATASET_TESTE=focos_teste no run_sql.sh."""
    constantes = constantes if constantes is not None else config.tudo()
    valores = {nome: constantes.get(nome, "") for nome in MARCADORES}
    valores["DATASET_ORIGEM"] = constantes["DATASET"]
    valores["DATASET"] = config.DATASET_TESTE if teste else constantes["DATASET"]
    return valores


def renderizar_texto(texto: str, teste: bool = False, constantes: dict[str, str] | None = None) -> str:
    """Troca os marcadores de um SQL já lido; erro se sobrar algum {{...}}."""
    for nome, valor in valores_marcadores(teste, constantes).items():
        texto = texto.replace("{{" + nome + "}}", valor)
    sobra = _SOBRA.search(texto)
    if sobra:
        raise MarcadorDesconhecido(
            f"Marcador {sobra.group(0)} não é do run_sql.sh ({', '.join(MARCADORES)}). "
            "Valor de execução vai como parâmetro do BigQuery (@nome)."
        )
    return texto


def renderizar(caminho: str, teste: bool = False) -> str:
    """Lê um .sql pelo caminho relativo à raiz do repositório (ex.: 'sql/ops/consultas/04_ultimo_status_saude.sql')."""
    texto = (config.PASTA_REPO / caminho).read_text(encoding="utf-8")
    return renderizar_texto(texto, teste)


def envolver_conferencia(texto: str) -> str:
    """Põe um SQL de conferência (que termina num SELECT com a coluna situacao) dentro de outro.

    Usado para a DAG ler o resultado de sql/bronze/03 e sql/silver/03 sem
    mudar esses arquivos. Tira o ponto e vírgula final.
    """
    corpo = texto.strip().rstrip(";").strip()
    return f"SELECT * FROM (\n{corpo}\n)"
