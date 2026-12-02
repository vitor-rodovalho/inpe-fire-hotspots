# Imagem do Flex Template do pipeline de streaming.
#
# Parte da imagem oficial do Beam (o mesmo Python e a mesma versão que os
# workers do Dataflow usam) e recebe o lançador de Flex Template do Google.
# Quando o job é iniciado pelo template, o Dataflow sobe esta imagem numa VM
# temporária, roda o main.py, que monta o grafo e envia o job, e desliga a VM.
#
# Os workers usam a imagem padrão do Beam da mesma versão e instalam o pacote
# focos_stream pelo setup.py (FLEX_TEMPLATE_PYTHON_SETUP_FILE), como o
# deploy.sh já fazia. Assim o template só precisa dos parâmetros do pipeline.
#
# Construída com o Docker local (Cloud Shell) em template_build.sh. O Cloud
# Build não serve: o Docker antigo do construtor dele não abre as camadas zstd
# da imagem do Beam.

# Versões fixas: o Beam aqui é o mesmo do apache-beam do requirements.txt
# testado (2.77.0), e o lançador é uma versão publicada pelo Google
FROM apache/beam_python3.12_sdk:2.77.0

COPY --from=gcr.io/dataflow-templates-base/python312-template-launcher-base:flex_templates_base_image_release_20261114_RC00 \
  /opt/google/dataflow/python_template_launcher /opt/google/dataflow/python_template_launcher

ARG PASTA=/template
WORKDIR ${PASTA}

COPY setup.py main.py ./
COPY focos_stream ./focos_stream

# O pacote instalado na imagem serve ao lançador (que importa focos_stream ao
# montar o grafo); o setup.py segue para os workers
RUN pip install --no-cache-dir .

ENV FLEX_TEMPLATE_PYTHON_PY_FILE="${PASTA}/main.py"
ENV FLEX_TEMPLATE_PYTHON_SETUP_FILE="${PASTA}/setup.py"

ENTRYPOINT ["/opt/apache/beam/boot"]
