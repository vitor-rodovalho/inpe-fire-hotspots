"""Logs estruturados: uma linha JSON por registro.

O Cloud Run lê cada linha JSON escrita na saída padrão como um log
estruturado: "severity" vira o nível e os outros campos ficam em jsonPayload,
onde dá para filtrar e medir. Exemplo, para os lotes das últimas horas:

    gcloud logging read 'resource.labels.service_name="api-foco-intenso"
        AND jsonPayload.rota="/predict/lote"' --limit=5

Os campos de cada requisição (rota, status, tempo_ms, tamanho_lote...) vão no
"extra" do logging, que este formatador copia para o JSON.
"""

import json
import logging
import sys

# =============================================================================
# Constantes
# =============================================================================
# Atributos que todo LogRecord tem; o que sobra é o que veio no "extra"
ATRIBUTOS_PADRAO = set(vars(logging.makeLogRecord({}))) | {"message", "asctime"}
# =============================================================================


class FormatoJson(logging.Formatter):
    def format(self, registro: logging.LogRecord) -> str:
        campos = {
            "severity": registro.levelname,
            "message": registro.getMessage(),
            "logger": registro.name,
        }
        campos.update({chave: valor for chave, valor in vars(registro).items() if chave not in ATRIBUTOS_PADRAO})
        if registro.exc_info:
            campos["excecao"] = self.formatException(registro.exc_info)
        # ensure_ascii: acentos viram ã e o Cloud Logging decodifica certo,
        # seja qual for a codificação da saída do contêiner
        return json.dumps(campos, ensure_ascii=True, default=str)


def configurar() -> None:
    """Troca o formato do logger raiz por JSON na saída padrão."""
    saida = logging.StreamHandler(sys.stdout)
    saida.setFormatter(FormatoJson())
    raiz = logging.getLogger()
    raiz.handlers[:] = [saida]
    raiz.setLevel(logging.INFO)
