# One image for the streaming Flex Template: the launcher (starts the job) and the Dataflow
# workers (sdk_container_image) both run it, so they have exactly the same packages:
# Beam, the etl code (ingestion + streaming) and common/ (taxi_features).
# Build context: repo root (needs etl/ and common/).
ARG BEAM_VERSION=2.76.0
FROM apache/beam_python3.12_sdk:${BEAM_VERSION}

# Flex Template launcher, from Google's launcher image (same pinned version as clean-trips)
COPY --from=gcr.io/dataflow-templates-base/python312-template-launcher-base@sha256:9255f29e4edbfc77c0466241a1091c690b5276413d2686a82425ab311d70b1c6 \
     /opt/google/dataflow/python_template_launcher /opt/google/dataflow/python_template_launcher

# Same pandas/numpy as the tested environment (etl/requirements.txt): they compute the features
RUN pip install --no-cache-dir pandas==2.2.3 numpy==1.26.4

# Shared feature code + the etl packages (ingestion, streaming), installed like any library
COPY common/ /opt/common/
COPY etl/setup.py /template/setup.py
COPY etl/ingestion/ /template/ingestion/
COPY etl/streaming/ /template/streaming/
RUN pip install --no-cache-dir /opt/common /template

# What the launcher runs; workers need no setup file (everything is installed above)
ENV FLEX_TEMPLATE_PYTHON_PY_FILE=/template/streaming/pipeline.py

# Smoke test (fails the build, so nothing is pushed): the pipeline and everything it imports
# load, and both programs the image must run are there
RUN cd / && python -c "import streaming.pipeline, taxi_features.features; print('imports OK')" \
 && test -x /opt/apache/beam/boot \
 && test -x /opt/google/dataflow/python_template_launcher

# Entrypoint = the Beam worker program, for the workers. The Flex Template service starts the
# launcher by its path above, so one image serves both
ENTRYPOINT ["/opt/apache/beam/boot"]
