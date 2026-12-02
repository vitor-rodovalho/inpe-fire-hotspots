"""config.py e sql.py: leitura do config.env e troca dos marcadores como o run_sql.sh."""

import datetime as dt
from pathlib import Path

import pytest

from comum import config, sql

RAIZ = Path(__file__).resolve().parents[2]


def test_le_config_env_com_variavel_comentario_e_aspas(tmp_path):
    arquivo = tmp_path / "config.env"
    arquivo.write_text(
        "# comentário\n"
        "PROJECT_ID=meu-projeto\n"
        'PROJECT_NAME="INPE Fire Hotspots"\n'
        "BUCKET=${PROJECT_ID}-data\n"
        "DATAFLOW_MAX_WORKERS=1                   # comentário no fim\n"
        "LITERAL='${PROJECT_ID}'\n"
        "VAZIO=\n"
        "URL=https://x.org/a#b\n",
        encoding="utf-8",
    )
    valores = config.ler_arquivo(arquivo)
    assert valores["PROJECT_ID"] == "meu-projeto"
    assert valores["PROJECT_NAME"] == "INPE Fire Hotspots"
    assert valores["BUCKET"] == "meu-projeto-data"
    assert valores["DATAFLOW_MAX_WORKERS"] == "1"
    assert valores["LITERAL"] == "${PROJECT_ID}"  # Aspas simples não expandem, como no bash
    assert valores["VAZIO"] == ""
    assert valores["URL"] == "https://x.org/a#b"  # "#" sem espaço antes não é comentário


def test_config_env_do_repositorio_tem_o_que_as_dags_usam():
    valores = config.tudo()
    assert valores["BUCKET"] == f"{valores['PROJECT_ID']}-data"
    assert valores["DATAFLOW_TEMPLATE"] == f"gs://{valores['BUCKET']}/dataflow/templates/focos-streaming.json"
    for nome in (
        "SEGREDO_ALERTA_SMTP", "SEGREDO_ALERTA_DESTINATARIOS", "SEGREDO_API_TOKEN", "JOB_DOWNLOAD", "JOB_REPLAY",
        "TOPICO_TESTE", "SAUDE_FRESCOR_MAX_MIN", "SAUDE_TAXA_FALHA_MAX", "SAUDE_FILA_IDADE_MAX_S",
        "SAUDE_DOWNLOAD_MAX_H", "INGESTAO_FATOR_REPLAY", "INGESTAO_DIAS_DOWNLOAD", "INGESTAO_COBERTURA_MIN",
        "INGESTAO_ESPERA_SILVER_MIN", "REINFERENCIA_TAMANHO_LOTE", "REINFERENCIA_PARALELO",
        "REINFERENCIA_MAX_FOCOS", "API_TIMEOUT_S", "API_TENTATIVAS", "AIRFLOW_URL_INTERFACE",
    ):
        assert valores[nome], nome
    assert config.inteiro("REINFERENCIA_TAMANHO_LOTE") <= 500  # Limite do /predict/lote


def test_valor_inexistente_da_erro_claro():
    with pytest.raises(KeyError, match="NAO_EXISTE"):
        config.valor("NAO_EXISTE")


def test_nomes_derivados():
    assert config.email_conta("SA_AIRFLOW") == "sa-airflow-focos@inpe-fire-hotspots.iam.gserviceaccount.com"
    assert config.objeto_diario(dt.date(2026, 11, 29)) == "raw/diario/focos_diario_br_20261129.csv"
    assert config.objeto_mensal(dt.date(2026, 10, 1)) == "raw/mensal/focos_mensal_br_202610.csv"
    assert config.separar_gcs("gs://b/pasta/x.json") == ("b", "pasta/x.json")
    assert config.dataset(teste=True) == "focos_teste"


def test_corpo_do_flex_template_usa_os_valores_do_deploy():
    corpo = config.corpo_flex_template(api_url="https://api.exemplo")["launchParameter"]
    assert corpo["jobName"] == "focos-streaming"
    assert corpo["parameters"]["assinatura"] == "focos-replay-dataflow"
    assert corpo["parameters"]["api-url"] == "https://api.exemplo"
    assert corpo["parameters"]["api-segredo"] == "api-foco-intenso-token"  # O nome do segredo, nunca o token
    assert corpo["environment"]["serviceAccountEmail"].startswith("sa-dataflow-focos@")
    assert corpo["environment"]["enableStreamingEngine"] is True


def test_parametros_do_template_sao_argumentos_do_pipeline():
    """Cada parâmetro mandado ao Flex Template precisa existir no pipeline/main.py da Frente A."""
    main = (RAIZ / "pipeline" / "main.py").read_text(encoding="utf-8")
    if '"--api-url"' not in main:
        pytest.skip("pipeline/main.py ainda sem o passo Inferir (branch da Frente A não integrado)")
    for nome in config.corpo_flex_template(api_url="x")["launchParameter"]["parameters"]:
        assert f'"--{nome}"' in main, f"--{nome} não é argumento do pipeline/main.py"


def test_marcadores_trocados_como_no_run_sql():
    texto = "SELECT * FROM `{{DATASET}}.x` WHERE d >= DATE '{{DATA_CORTE}}' -- {{DATASET_ORIGEM}}"
    assert sql.renderizar_texto(texto) == "SELECT * FROM `focos.x` WHERE d >= DATE '2026-10-01' -- focos"
    assert "`focos_teste.x`" in sql.renderizar_texto(texto, teste=True)
    assert "-- focos" in sql.renderizar_texto(texto, teste=True)  # DATASET_ORIGEM não muda no modo teste


def test_marcador_desconhecido_e_erro_e_nao_texto_vazio():
    with pytest.raises(sql.MarcadorDesconhecido, match="DIA"):
        sql.renderizar_texto("SELECT {{DIA}}")


@pytest.mark.parametrize("arquivo", sorted(str(p.relative_to(RAIZ)) for p in (RAIZ / "sql").rglob("*.sql")))
def test_todo_sql_do_repositorio_renderiza_sem_sobra(arquivo):
    """Nenhum .sql usa marcador que o run_sql.sh não conhece (o Jinja apagaria sem avisar)."""
    assert "{{" not in sql.renderizar(arquivo)


def test_envolver_conferencia_tira_o_ponto_e_virgula():
    assert sql.envolver_conferencia("SELECT 1 AS situacao;\n") == "SELECT * FROM (\nSELECT 1 AS situacao\n)"
