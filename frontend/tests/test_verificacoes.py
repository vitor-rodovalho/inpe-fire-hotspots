import math

from painel import verificacoes


def test_valor_com_a_unidade_de_cada_verificacao():
    assert verificacoes.valor_legivel("api_health", 140.0) == "140 ms"
    assert verificacoes.valor_legivel("api_health", 30012.0) == "30,0 s"
    assert verificacoes.valor_legivel("dataflow_estado", 1.0) == "ligado"
    assert verificacoes.valor_legivel("dataflow_estado", 0.0) == "desligado"
    assert verificacoes.valor_legivel("pubsub_fila", 25000.0) == "25.000 mensagens"
    assert verificacoes.valor_legivel("silver_frescor", 0.4) == "0,4 min"
    assert verificacoes.valor_legivel("taxa_falha_api", 0.0951) == "9,5%"
    assert verificacoes.valor_legivel("job_download", 6.2) == "6,2 h desde o último sucesso"
    assert verificacoes.valor_legivel("conciliacao_streaming", 0.9913) == "cobertura média 99,1%"
    assert verificacoes.valor_legivel("outra", 2.5) == "2.5"


def test_valor_nulo_nao_aparece():
    assert verificacoes.valor_legivel("api_health", None) is None
    assert verificacoes.valor_legivel("api_health", math.nan) is None


def test_detalhe_da_conciliacao_vira_resumo():
    detalhe = (
        '{"mes":"2026-10-01","dias_publicados":2,"dias":['
        '{"dia":"2026-10-07","oficial":100,"streaming":97,"cobertura":0.97},'
        '{"dia":"2026-10-08","oficial":200,"streaming":198,"cobertura":0.99}]}'
    )
    assert verificacoes.detalhe_legivel("conciliacao_streaming", detalhe) == (
        "2 dia(s) publicado(s); pior dia 07/10: 97,0% (97 de 100 focos)"
    )
    assert len(verificacoes.dias_conciliacao(detalhe)) == 2


def test_conciliacao_sem_dias_publicados():
    detalhe = '{"mes":"2026-10-01","dias_publicados":0,"dias":[]}'
    assert verificacoes.dias_conciliacao(detalhe) == []
    assert verificacoes.detalhe_legivel("conciliacao_streaming", detalhe) == detalhe


def test_detalhe_do_health_e_longo():
    corpo = 'HTTP 200 {"status":"ok","versao_modelo":"foco_intenso_v1"}'
    assert verificacoes.detalhe_legivel("api_health", corpo) == "HTTP 200, modelo foco_intenso_v1"
    assert verificacoes.detalhe_legivel("api_health", "sem resposta") == "sem resposta"
    longo = "erro ao verificar: " + "x" * 500
    resumido = verificacoes.detalhe_legivel("pubsub_fila", longo)
    assert len(resumido) == verificacoes.TAMANHO_MAX_DETALHE and resumido.endswith("...")
    assert verificacoes.detalhe_legivel("pubsub_fila", None) == ""
    assert verificacoes.detalhe_legivel("pubsub_fila", math.nan) == ""


def test_dias_conciliacao_ignora_texto_que_nao_e_json():
    assert verificacoes.dias_conciliacao("fila vazia") == []
    assert verificacoes.dias_conciliacao(None) == []
    assert verificacoes.dias_conciliacao("[1, 2]") == []
