"""Pluggable streaming sinks for low-memory direct-to-destination ingestion."""

import asyncio
import json
import sys
from dataclasses import dataclass
from datetime import date, datetime
from pathlib import Path
from typing import Any, Protocol

import httpx

from caatch_ingestion.loader import load_dataset_to_database
from caatch_ingestion.retry import RetryPolicy, retry_async
from caatch_ingestion.storage import ParquetStore
from caatch_ingestion.transform import TransformedDataset


@dataclass(frozen=True)
class SinkMetrics:
    entities_written: int = 0
    connections_written: int = 0
    sources_written: int = 0


class DataSink(Protocol):
    """Streaming destination accepting normalized micro-batches."""

    name: str

    async def emit(
        self, dataset: TransformedDataset, *, batch_id: str
    ) -> SinkMetrics: ...

    async def aclose(self) -> None: ...


def _json_default(obj: Any) -> Any:
    if isinstance(obj, (datetime, date)):
        return obj.isoformat()
    return str(obj)


class ParquetSink:
    """Streams micro-batches straight into Hive-partitioned Parquet in O(batch) RAM."""

    name = "parquet"

    def __init__(self, store: ParquetStore) -> None:
        self._store = store

    async def emit(self, dataset: TransformedDataset, *, batch_id: str) -> SinkMetrics:
        if (
            dataset.entities.height == 0
            and dataset.connections.height == 0
            and dataset.sources.height == 0
            and dataset.catalog.height == 0
        ):
            return SinkMetrics()
        self._store.append_batch_only(dataset, run_id=batch_id)
        return SinkMetrics(
            entities_written=dataset.entities.height,
            connections_written=dataset.connections.height,
            sources_written=dataset.sources.height,
        )

    async def aclose(self) -> None:
        return None


def _append_text_sync(out_path: Path, blob: str) -> None:
    out_path.parent.mkdir(parents=True, exist_ok=True)
    with out_path.open("a", encoding="utf-8") as fh:
        fh.write(blob)


class JsonlSink:
    """Streams normalized entities, connections, and sources as NDJSON to file or stdout."""

    def __init__(self, target: str) -> None:
        self._target = target
        self.name = f"jsonl:{target}"

    async def emit(self, dataset: TransformedDataset, *, batch_id: str) -> SinkMetrics:
        lines: list[str] = []
        for rec_type, df in (
            ("entity", dataset.entities),
            ("connection", dataset.connections),
            ("source", dataset.sources),
        ):
            for row in df.iter_rows(named=True):
                payload = {"record_type": rec_type, "batch_id": batch_id, **row}
                lines.append(
                    json.dumps(payload, default=_json_default, ensure_ascii=False)
                )

        if not lines:
            return SinkMetrics()

        blob = "\n".join(lines) + "\n"
        if self._target == "-":
            sys.stdout.write(blob)
            sys.stdout.flush()
        else:
            await asyncio.to_thread(_append_text_sync, Path(self._target), blob)

        return SinkMetrics(
            entities_written=dataset.entities.height,
            connections_written=dataset.connections.height,
            sources_written=dataset.sources.height,
        )

    async def aclose(self) -> None:
        return None


class WebhookSink:
    """Streams JSON micro-batches over HTTP POST with exponential backoff and retries."""

    def __init__(
        self,
        url: str,
        *,
        retry_policy: RetryPolicy | None = None,
        timeout_seconds: float = 30.0,
        http_client: httpx.AsyncClient | None = None,
    ) -> None:
        self._url = url
        self.name = f"webhook:{url}"
        self._retry_policy = retry_policy or RetryPolicy()
        self._owns_client = http_client is None
        self._client = http_client or httpx.AsyncClient(timeout=timeout_seconds)

    async def emit(self, dataset: TransformedDataset, *, batch_id: str) -> SinkMetrics:
        if (
            dataset.entities.height == 0
            and dataset.connections.height == 0
            and dataset.sources.height == 0
        ):
            return SinkMetrics()

        body = json.dumps(
            {
                "batch_id": batch_id,
                "entities": dataset.entities.to_dicts(),
                "connections": dataset.connections.to_dicts(),
                "sources": dataset.sources.to_dicts(),
            },
            default=_json_default,
            ensure_ascii=False,
        )

        async def _post() -> None:
            resp = await self._client.post(
                self._url,
                content=body.encode("utf-8"),
                headers={"Content-Type": "application/json"},
            )
            if resp.status_code == 429 or resp.status_code >= 500:
                resp.raise_for_status()
            resp.raise_for_status()

        await retry_async(
            _post,
            policy=self._retry_policy,
            retry_on=(httpx.HTTPError, httpx.TimeoutException),
        )
        return SinkMetrics(
            entities_written=dataset.entities.height,
            connections_written=dataset.connections.height,
            sources_written=dataset.sources.height,
        )

    async def aclose(self) -> None:
        if self._owns_client:
            await self._client.aclose()


class DatabaseSink:
    """Streams micro-batches directly to CockroachDB/PostgreSQL/SQLite via UNNEST upserts."""

    def __init__(
        self,
        database_url: str,
        *,
        batch_size: int = 2000,
        retry_policy: RetryPolicy | None = None,
    ) -> None:
        self._database_url = database_url
        self._batch_size = batch_size
        self._retry_policy = retry_policy or RetryPolicy()
        self.name = "database"

    async def emit(self, dataset: TransformedDataset, *, batch_id: str) -> SinkMetrics:
        if (
            dataset.entities.height == 0
            and dataset.connections.height == 0
            and dataset.sources.height == 0
        ):
            return SinkMetrics()

        async def _upsert() -> SinkMetrics:
            stats = await load_dataset_to_database(
                dataset,
                self._database_url,
                batch_size=self._batch_size,
            )
            return SinkMetrics(
                entities_written=stats.entities_loaded,
                connections_written=stats.connections_loaded,
                sources_written=stats.sources_loaded,
            )

        return await retry_async(_upsert, policy=self._retry_policy)

    async def aclose(self) -> None:
        return None


class MultiSink:
    """Fan-out sink streaming each micro-batch to multiple destinations."""

    def __init__(self, sinks: list[DataSink]) -> None:
        self._sinks = sinks
        self.name = "+".join(s.name for s in sinks)

    async def emit(self, dataset: TransformedDataset, *, batch_id: str) -> SinkMetrics:
        last = SinkMetrics()
        for sink in self._sinks:
            last = await sink.emit(dataset, batch_id=batch_id)
        return last

    async def aclose(self) -> None:
        for sink in self._sinks:
            await sink.aclose()


def build_sink(
    specs: list[str] | None,
    *,
    store: ParquetStore,
    retry_policy: RetryPolicy | None = None,
) -> DataSink:
    """Build a streaming sink (or MultiSink) from CLI/env destination URIs.

    Supported specs:
    - `parquet` (default Hive-partitioned Parquet store)
    - `jsonl://-` (stdout NDJSON stream) or `jsonl:///path/to/stream.jsonl`
    - `http://...` or `https://...` (webhook JSON micro-batch sink)
    - `cockroachdb+asyncpg://...`, `postgresql://...`, `sqlite:///...` (direct DB stream)
    """
    raw_specs = [s.strip() for s in (specs or ["parquet"]) if s.strip()]
    if not raw_specs:
        raw_specs = ["parquet"]

    built: list[DataSink] = []
    for spec in raw_specs:
        if spec == "parquet":
            built.append(ParquetSink(store))
        elif spec.startswith("jsonl://"):
            built.append(JsonlSink(spec[len("jsonl://") :]))
        elif spec.startswith(("http://", "https://")):
            built.append(WebhookSink(spec, retry_policy=retry_policy))
        elif spec.startswith(
            (
                "cockroachdb+asyncpg://",
                "cockroachdb://",
                "postgresql+asyncpg://",
                "postgresql://",
                "postgres://",
                "sqlite:///",
                "sqlite+aiosqlite:///",
            )
        ):
            built.append(DatabaseSink(spec, retry_policy=retry_policy))
        else:
            raise ValueError(
                f"Unsupported sink spec {spec!r}. Use 'parquet', 'jsonl://-', "
                "'jsonl:///path', 'https://...', or a database URL."
            )

    if len(built) == 1:
        return built[0]
    return MultiSink(built)
