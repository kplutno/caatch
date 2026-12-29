FROM python:3.12-slim

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    POETRY_VIRTUALENVS_CREATE=false \
    POETRY_NO_INTERACTION=1 \
    FASTEMBED_CACHE_PATH=/app/.fastembed_cache \
    CAATCH_EMBEDDING_BACKEND=fastembed \
    CAATCH_EMBEDDING_MODEL=sentence-transformers/paraphrase-multilingual-MiniLM-L12-v2 \
    CAATCH_EMBEDDING_THREADS=2 \
    OMP_NUM_THREADS=2

RUN pip install --no-cache-dir "poetry==2.5.4"

WORKDIR /app

COPY pyproject.toml poetry.lock* README.md ./
RUN poetry install --only main --no-root

COPY caatch_ingestion ./caatch_ingestion
COPY config ./config
RUN poetry install --only main

# Pre-bake the pretrained multilingual ONNX embedding model so K8s pods start fast & offline
RUN mkdir -p /app/.fastembed_cache \
    && python -c "from caatch_ingestion.embeddings import PretrainedMultilingualEmbedder; dim = PretrainedMultilingualEmbedder().warm_up(); print(f'Warmed pretrained multilingual model (dim={dim})')"

RUN useradd --create-home --uid 10001 caatch && mkdir -p /data && chown -R caatch:caatch /app /data
USER caatch

VOLUME ["/data"]
ENTRYPOINT ["caatch-ingest", "--data-dir", "/data"]
CMD ["inspect"]
