# Imagem dos geradores de dados, usada pelos dois Cloud Run Jobs:
#
#   job-download-inpe  python3 download_inpe.py   (INPE -> Cloud Storage)
#   job-replay-focos   python3 replay_pubsub.py   (Cloud Storage -> Pub/Sub)
#
# O script vem no comando de cada Job e os argumentos (dia, ritmo, limite) em
# cada execução, para o Airflow trocar só os argumentos. As constantes
# (projeto, bucket, tópico, pastas) chegam como variáveis de ambiente, lidas
# do config.env por infra/11_cloud_run_jobs.sh.
#
# Teste local:
#   docker build -t jobs-ingestao ingestion/
#   docker run --rm jobs-ingestao replay_pubsub.py --help

FROM python:3.12-slim-bookworm

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    PYTHONIOENCODING=utf-8 \
    PIP_NO_CACHE_DIR=1 \
    PIP_DISABLE_PIP_VERSION_CHECK=1 \
    REPLAY_ARQUIVO_ESTADO=/tmp/replay_state.json

WORKDIR /srv

# Dependências antes do código: mudar o código não refaz esta camada
COPY requirements.txt .
RUN pip install -r requirements.txt

COPY common.py download_inpe.py replay_pubsub.py ./

# Roda sem privilégios de root; só o /tmp é gravável
RUN useradd --uid 10001 --no-create-home ingestao
USER ingestao

ENTRYPOINT ["python3"]
CMD ["download_inpe.py", "--help"]
