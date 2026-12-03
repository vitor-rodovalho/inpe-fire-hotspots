import datetime as dt
import re

import pytest

from painel import config, consultas

CONSULTAS = [
    consultas.sql_focos_recentes(6, 1000),
    consultas.sql_dias_recentes(),
    consultas.sql_janelas(dt.date(2026, 10, 7), dt.date(2026, 10, 8)),
    consultas.sql_monitoramento(),
    consultas.sql_desempenho(6),
    consultas.sql_saude_atual(),
    consultas.sql_saude_historico(),
]


@pytest.mark.parametrize("sql, _", CONSULTAS)
def test_painel_so_le_views_do_dataset_configurado(sql, _):
    tabelas = re.findall(r"`([^`]+)`", sql)
    assert tabelas, "a consulta não lê nenhuma tabela"
    for tabela in tabelas:
        projeto, dataset, nome = tabela.split(".")
        assert (projeto, dataset) == (config.PROJECT_ID, config.DATASET)
        assert nome.startswith("vw_"), f"o painel só lê views (manifesto, seção 7.5): {nome}"


@pytest.mark.parametrize("sql, parametros", CONSULTAS)
def test_todo_parametro_do_sql_e_passado(sql, parametros):
    no_sql = set(re.findall(r"@(\w+)", sql))
    assert no_sql == {p.name for p in parametros}


def test_janelas_filtra_os_dias_pedidos():
    sql, parametros = consultas.sql_janelas(dt.date(2026, 10, 7), dt.date(2026, 10, 8))
    assert "data_deteccao BETWEEN @primeiro_dia AND @ultimo_dia" in sql
    assert {p.name: p.value for p in parametros} == {
        "primeiro_dia": dt.date(2026, 10, 7), "ultimo_dia": dt.date(2026, 10, 8)
    }


def test_focos_recentes_conta_os_totais_antes_do_limite():
    sql, _ = consultas.sql_focos_recentes(3, 500)
    assert "COUNT(*) OVER () AS total_focos" in sql
    assert sql.index("OVER ()") < sql.index("LIMIT @limite")


def test_focos_recentes_limita_horas_e_pontos():
    _, parametros = consultas.sql_focos_recentes(3, 500)
    assert {p.name: p.value for p in parametros} == {"horas": 3, "limite": 500}
