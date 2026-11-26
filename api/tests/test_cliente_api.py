"""cliente_api: resposta que não é JSON e gravar_secao (três scripts no mesmo docs/api_evidence.md)."""

import io
import urllib.error
import urllib.request

import cliente_api
from cliente_api import gravar_secao


def test_resposta_html_do_cloud_run_nao_quebra_o_cliente(monkeypatch):
    """Um 403 ou 503 do Cloud Run vem como página HTML; o cliente devolve o status, sem exceção."""

    def responder_html(pedido, timeout):
        raise urllib.error.HTTPError(pedido.full_url, 403, "Forbidden", {}, io.BytesIO(b"\n<html>Error 403</html>"))

    monkeypatch.setattr(urllib.request, "urlopen", responder_html)
    status, corpo, _ = cliente_api.chamar("https://exemplo/predict", {"lat": 1})
    assert status == 403
    assert "Error 403" in corpo["resposta_nao_json"]


def test_cria_o_arquivo_e_acrescenta_secoes(tmp_path):
    arquivo = tmp_path / "evidencia.md"
    gravar_secao(arquivo, "testes", ["linha de teste"])
    gravar_secao(arquivo, "carga-1", ["linha de carga"])
    texto = arquivo.read_text(encoding="utf-8")
    assert texto.startswith("# Evidências da API\n")
    assert texto.index("linha de teste") < texto.index("linha de carga")


def test_reescreve_so_a_propria_secao(tmp_path):
    arquivo = tmp_path / "evidencia.md"
    arquivo.write_text("# Título\n\nTexto fixo.\n", encoding="utf-8")
    gravar_secao(arquivo, "testes", ["versão 1"])
    gravar_secao(arquivo, "carga-1", ["carga"])
    gravar_secao(arquivo, "testes", ["versão 2 com \\1 e $ literais"])
    texto = arquivo.read_text(encoding="utf-8")
    assert "Texto fixo." in texto and "carga" in texto
    assert "versão 1" not in texto
    assert "versão 2 com \\1 e $ literais" in texto
    assert texto.count("<!-- inicio:testes -->") == 1
