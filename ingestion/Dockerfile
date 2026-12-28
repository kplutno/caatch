FROM python:3.12-slim

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    POETRY_VIRTUALENVS_CREATE=false \
    POETRY_NO_INTERACTION=1

RUN pip install --no-cache-dir "poetry==2.5.4"

WORKDIR /app

COPY pyproject.toml poetry.lock* README.md ./
RUN poetry install --only main --no-root

COPY caatch_ingestion ./caatch_ingestion
COPY config ./config
RUN poetry install --only main

RUN useradd --create-home --uid 10001 caatch && mkdir -p /data && chown -R caatch:caatch /app /data
USER caatch

VOLUME ["/data"]
ENTRYPOINT ["caatch-ingest", "--data-dir", "/data"]
CMD ["inspect"]
