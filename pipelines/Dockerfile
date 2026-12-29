FROM python:3.12-slim

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    POETRY_VIRTUALENVS_CREATE=false \
    POETRY_NO_INTERACTION=1 \
    CAATCH_REFERENCE_DATA_DIR=/app/data \
    FASTEMBED_CACHE_PATH=/app/.fastembed_cache \
    CAATCH_EMBEDDING_BACKEND=fastembed \
    CAATCH_EMBEDDING_MODEL=sentence-transformers/paraphrase-multilingual-MiniLM-L12-v2 \
    CAATCH_EMBEDDING_THREADS=2 \
    OMP_NUM_THREADS=2

RUN pip install --no-cache-dir "poetry==2.5.4"

WORKDIR /app

COPY pyproject.toml poetry.lock* README.md ./
RUN poetry install --only main --no-root

COPY caatch_pipelines ./caatch_pipelines
COPY config ./config
COPY data ./data
RUN poetry install --only main

# Fail-fast verify YAML reference data loads + pre-bake the pretrained multilingual ONNX model
RUN mkdir -p /app/.fastembed_cache \
    && python -c "from caatch_pipelines.reference_data import load_media_outlets_yaml, load_geo_scopes_yaml, load_weight_policies_yaml; assert len(load_media_outlets_yaml()) >= 200 and len(load_geo_scopes_yaml()) >= 15 and len(load_weight_policies_yaml()[1]) >= 10; print('Verified YAML reference datasets in /app/data')" \
    && python -c "from caatch_pipelines.embeddings import PretrainedMultilingualEmbedder; dim = PretrainedMultilingualEmbedder().warm_up(); print(f'Warmed pretrained multilingual model (dim={dim})')"

RUN useradd --create-home --uid 10001 caatch && mkdir -p /data && chown -R 10001:10001 /app /data
USER 10001

VOLUME ["/data"]
ENTRYPOINT ["caatch-pipelines", "--data-dir", "/data"]
CMD ["inspect"]
