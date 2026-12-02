# Imagem do painel (Streamlit) para o Cloud Run.
#
# O painel só lê views do BigQuery, com a conta de serviço do Cloud Run, e
# chama a API no simulador com o token que o Cloud Run injeta do Secret
# Manager (--set-secrets). Nenhum segredo fica na imagem.
#
# Teste local, com a sua credencial do gcloud montada no contêiner:
#   docker build -t app-focos-painel frontend/
#   docker run --rm -p 8080:8080 -e DATASET=focos_teste \
#     -v "$HOME/.config/gcloud:/home/painel/.config/gcloud:ro" app-focos-painel

FROM python:3.12-slim-bookworm

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    PYTHONIOENCODING=utf-8 \
    PIP_NO_CACHE_DIR=1 \
    PIP_DISABLE_PIP_VERSION_CHECK=1 \
    PORT=8080

WORKDIR /srv

# Dependências antes do código: mudar o código não refaz esta camada
COPY requirements.txt .
RUN pip install -r requirements.txt

COPY .streamlit ./.streamlit
COPY app.py .
COPY painel ./painel
COPY paginas ./paginas

# Roda sem privilégios de root
RUN useradd --uid 10001 --create-home painel
USER painel

EXPOSE 8080

# O Cloud Run define PORT; "exec" faz o Streamlit receber o sinal de parada
CMD ["sh", "-c", "exec streamlit run app.py --server.port=${PORT} --server.address=0.0.0.0"]
