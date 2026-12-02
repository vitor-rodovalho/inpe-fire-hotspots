# Imagem do Flex Template do pipeline de streaming.
#
# Parte da imagem base de Flex Template do Google para Python 3.12, que já é
# uma imagem do Beam com o lançador do template. Quando o job é iniciado pelo
# template, o Dataflow sobe esta imagem numa VM temporária, roda o main.py, que
# monta o grafo e envia o job, e desliga a VM.
#
# Os workers usam a imagem padrão do Beam da mesma versão e instalam o pacote
# focos_stream pelo setup.py (FLEX_TEMPLATE_PYTHON_SETUP_FILE), como o
# deploy.sh já fazia. Assim o template só precisa dos parâmetros do pipeline.
#

# Versões fixas: o lançador é uma versão publicada pelo Google, e o Beam é
# fixado abaixo na versão testada (a do requirements.txt usado nos testes)
FROM gcr.io/dataflow-templates-base/python312-template-launcher-base:flex_templates_base_image_release_20261114_RC00

ARG VERSAO_BEAM=2.77.0
ARG PASTA=/template
WORKDIR ${PASTA}

COPY setup.py main.py ./
COPY focos_stream ./focos_stream

# O pacote instalado na imagem serve ao lançador (que importa focos_stream ao
# montar o grafo); o setup.py segue para os workers. Se a base já tiver esta
# versão do Beam, o pip não baixa nada
RUN pip install --no-cache-dir "apache-beam[gcp]==${VERSAO_BEAM}" .

ENV FLEX_TEMPLATE_PYTHON_PY_FILE="${PASTA}/main.py"
ENV FLEX_TEMPLATE_PYTHON_SETUP_FILE="${PASTA}/setup.py"

ENTRYPOINT ["/opt/apache/beam/boot"]
