# Imagem do Airflow da Frente C: a oficial, mais duas peças.
#
#   - google-cloud-cli: as DAGs reaproveitam scripts das outras frentes em vez
#     de repetir os comandos deles: pipeline/deploy.sh (sobe o Dataflow quando
#     não há Flex Template) e api/instancias_minimas.sh (liga e desliga a
#     instância mínima da API). Traz também o bq.
#   - /opt/venv-beam: o Apache Beam do pipeline/requirements.txt num ambiente
#     separado, para não brigar com as dependências do Airflow. O deploy.sh
#     roda com esse Python (o Dataflow usa a mesma versão do Python de quem sobe).
#
# Os providers do Google (BigQuery, Cloud Run, Dataflow, GCS, Secret Manager)
# já vêm na imagem oficial.
#
# Contexto do build: a raiz do repositório (veja docker-compose.yaml), para
# copiar o pipeline/requirements.txt. Plano B do manifesto (Airflow 2.10):
#   AIRFLOW_IMAGE=apache/airflow:2.10.5 no orchestration/.env

ARG AIRFLOW_IMAGE=apache/airflow:3.4.0
FROM ${AIRFLOW_IMAGE}

USER root
RUN apt-get update \
 && apt-get install -y --no-install-recommends apt-transport-https ca-certificates gnupg curl \
 && curl -fsSL https://packages.cloud.google.com/apt/doc/apt-key.gpg \
      | gpg --dearmor -o /usr/share/keyrings/cloud.google.gpg \
 && echo "deb [signed-by=/usr/share/keyrings/cloud.google.gpg] https://packages.cloud.google.com/apt cloud-sdk main" \
      > /etc/apt/sources.list.d/google-cloud-sdk.list \
 && apt-get update \
 && apt-get install -y --no-install-recommends google-cloud-cli \
 && apt-get autoremove -y && apt-get clean && rm -rf /var/lib/apt/lists/*

COPY pipeline/requirements.txt /tmp/requirements-pipeline.txt
RUN python -m venv /opt/venv-beam \
 && /opt/venv-beam/bin/pip install --no-cache-dir -r /tmp/requirements-pipeline.txt

USER airflow
# Provider do Apache Beam: os operadores do Dataflow do provider do Google
# (Flex Template e drenagem) dependem dele. Instalado com as constraints
# oficiais da versão do Airflow, para nenhuma dependência do Airflow mudar.
RUN PY=$(python -c 'import sys; print(f"{sys.version_info.major}.{sys.version_info.minor}")') \
 && pip install --no-cache-dir "apache-airflow==${AIRFLOW_VERSION}" apache-airflow-providers-apache-beam \
      --constraint "https://raw.githubusercontent.com/apache/airflow/constraints-${AIRFLOW_VERSION}/constraints-${PY}.txt"

COPY orchestration/requirements.txt /tmp/requirements-airflow.txt
# A versão do Airflow vai junto para o pip nunca trocar o Airflow da imagem
RUN pip install --no-cache-dir "apache-airflow==${AIRFLOW_VERSION}" -r /tmp/requirements-airflow.txt
