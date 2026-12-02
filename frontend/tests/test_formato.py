from painel import formato


def test_inteiro_usa_ponto_no_milhar():
    assert formato.inteiro(1234567) == "1.234.567"
    assert formato.inteiro(12) == "12"


def test_decimal_usa_virgula():
    assert formato.decimal(1234.5678, 1) == "1.234,6"
    assert formato.decimal(0.1966) == "0,197"
    assert formato.decimal(None) == "-"


def test_percentual_usa_virgula():
    assert formato.percentual(0.979) == "97,9%"
    assert formato.percentual(0.0211, 2) == "2,11%"
    assert formato.percentual(None) == "-"
