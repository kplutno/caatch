"""High-throughput bulk loader from partitioned Parquet into CockroachDB/PostgreSQL or SQLite."""

import sqlite3
import uuid
from dataclasses import dataclass
from datetime import datetime
from typing import Any

import asyncpg
import polars as pl

from caatch_ingestion.storage import ParquetStore


@dataclass(frozen=True)
class LoadStats:
    """Row counts processed by a Parquet -> Database bulk load."""

    entities_loaded: int
    connections_loaded: int
    sources_loaded: int


def _normalize_asyncpg_dsn(database_url: str) -> str:
    for prefix in ("cockroachdb+asyncpg://", "postgresql+asyncpg://"):
        if database_url.startswith(prefix):
            return "postgresql://" + database_url[len(prefix) :]
    if database_url.startswith("cockroachdb://"):
        return "postgresql://" + database_url[len("cockroachdb://") :]
    return database_url


def _extract_sqlite_path(database_url: str) -> str:
    for prefix in ("sqlite+aiosqlite:///", "sqlite:///"):
        if database_url.startswith(prefix):
            return database_url[len(prefix) :]
    raise ValueError(f"Unsupported SQLite URL: {database_url}")


def _to_naive_utc(val: datetime | None) -> datetime | None:
    if val is None:
        return None
    return val.replace(tzinfo=None)


def _iter_slices(df: pl.DataFrame, batch_size: int) -> list[pl.DataFrame]:
    if df.height == 0:
        return []
    return [df.slice(offset, batch_size) for offset in range(0, df.height, batch_size)]


async def _load_postgres_or_cockroach(
    entities_df: pl.DataFrame,
    connections_df: pl.DataFrame,
    sources_df: pl.DataFrame,
    database_url: str,
    batch_size: int,
) -> LoadStats:
    """Bulk-load via asyncpg binary COPY into temp staging tables + set-based UPSERT."""
    dsn = _normalize_asyncpg_dsn(database_url)
    conn = await asyncpg.connect(dsn)
    try:
        async with conn.transaction():
            # 1. Entities
            if entities_df.height > 0:
                await conn.execute(
                    """
                    CREATE TEMP TABLE _stage_entity (
                        id UUID NOT NULL,
                        type TEXT NOT NULL,
                        external_id TEXT,
                        name TEXT NOT NULL,
                        description TEXT,
                        occurred_at TIMESTAMP,
                        ingested_at TIMESTAMP
                    ) ON COMMIT DROP
                    """
                )
                for chunk in _iter_slices(entities_df, batch_size):
                    entity_records = [
                        (
                            uuid.UUID(r["id"]),
                            str(r["entity_type"]),
                            r["external_id"],
                            r["name"],
                            r["description"],
                            _to_naive_utc(r["occurred_at"]),
                            _to_naive_utc(r["ingested_at"]),
                        )
                        for r in chunk.iter_rows(named=True)
                    ]
                    await conn.copy_records_to_table(
                        "_stage_entity",
                        records=entity_records,
                        columns=[
                            "id",
                            "type",
                            "external_id",
                            "name",
                            "description",
                            "occurred_at",
                            "ingested_at",
                        ],
                    )
                await conn.execute(
                    """
                    INSERT INTO entity (
                        id, type, external_id, name, description,
                        occurred_at, ingested_at, origin
                    )
                    SELECT
                        id, type, external_id, name, description,
                        occurred_at, ingested_at, 'ingested'
                    FROM _stage_entity
                    ON CONFLICT (id) DO UPDATE SET
                        external_id = EXCLUDED.external_id,
                        name = EXCLUDED.name,
                        description = EXCLUDED.description,
                        occurred_at = EXCLUDED.occurred_at,
                        ingested_at = EXCLUDED.ingested_at
                    WHERE entity.origin != 'manual'
                    """
                )

            # 2. Connections
            if connections_df.height > 0:
                await conn.execute(
                    """
                    CREATE TEMP TABLE _stage_connection (
                        id UUID NOT NULL,
                        source_id UUID NOT NULL,
                        target_id UUID NOT NULL,
                        label TEXT NOT NULL,
                        description TEXT,
                        start_time TIMESTAMP,
                        end_time TIMESTAMP
                    ) ON COMMIT DROP
                    """
                )
                for chunk in _iter_slices(connections_df, batch_size):
                    conn_records = [
                        (
                            uuid.UUID(r["id"]),
                            uuid.UUID(r["source_id"]),
                            uuid.UUID(r["target_id"]),
                            str(r["label"]),
                            r["description"],
                            _to_naive_utc(r["start_time"]),
                            _to_naive_utc(r["end_time"]),
                        )
                        for r in chunk.iter_rows(named=True)
                    ]
                    await conn.copy_records_to_table(
                        "_stage_connection",
                        records=conn_records,
                        columns=[
                            "id",
                            "source_id",
                            "target_id",
                            "label",
                            "description",
                            "start_time",
                            "end_time",
                        ],
                    )
                await conn.execute(
                    """
                    INSERT INTO connection (
                        id, source_id, target_id, label, description,
                        start_time, end_time, origin
                    )
                    SELECT
                        id, source_id, target_id, label, description,
                        start_time, end_time, 'ingested'
                    FROM _stage_connection
                    ON CONFLICT (id) DO UPDATE SET
                        description = EXCLUDED.description,
                        start_time = EXCLUDED.start_time,
                        end_time = EXCLUDED.end_time
                    WHERE connection.origin != 'manual'
                    """
                )

            # 3. Source references (provenance)
            if sources_df.height > 0:
                await conn.execute(
                    """
                    CREATE TEMP TABLE _stage_source (
                        id UUID NOT NULL,
                        target_type TEXT NOT NULL,
                        target_id UUID NOT NULL,
                        source_name TEXT NOT NULL,
                        external_id TEXT NOT NULL,
                        url TEXT NOT NULL,
                        title TEXT,
                        revision_id TEXT,
                        fetched_at TIMESTAMP NOT NULL
                    ) ON COMMIT DROP
                    """
                )
                for chunk in _iter_slices(sources_df, batch_size):
                    source_records = [
                        (
                            uuid.UUID(r["id"]),
                            str(r["target_type"]),
                            uuid.UUID(r["target_id"]),
                            str(r["source_name"]),
                            r["external_id"],
                            r["url"],
                            r["title"],
                            r["revision_id"],
                            _to_naive_utc(r["fetched_at"]),
                        )
                        for r in chunk.iter_rows(named=True)
                    ]
                    await conn.copy_records_to_table(
                        "_stage_source",
                        records=source_records,
                        columns=[
                            "id",
                            "target_type",
                            "target_id",
                            "source_name",
                            "external_id",
                            "url",
                            "title",
                            "revision_id",
                            "fetched_at",
                        ],
                    )
                await conn.execute(
                    """
                    INSERT INTO source_reference (
                        id, target_type, target_id, source_name,
                        external_id, url, title, revision_id, fetched_at
                    )
                    SELECT
                        id, target_type, target_id, source_name,
                        external_id, url, title, revision_id, fetched_at
                    FROM _stage_source
                    ON CONFLICT (id) DO UPDATE SET
                        title = EXCLUDED.title,
                        revision_id = EXCLUDED.revision_id,
                        fetched_at = EXCLUDED.fetched_at
                    """
                )
    finally:
        await conn.close()

    return LoadStats(
        entities_loaded=entities_df.height,
        connections_loaded=connections_df.height,
        sources_loaded=sources_df.height,
    )


def _fmt_dt_sqlite(val: datetime | None) -> str | None:
    if val is None:
        return None
    return val.replace(tzinfo=None).isoformat(sep=" ")


def _load_sqlite(
    entities_df: pl.DataFrame,
    connections_df: pl.DataFrame,
    sources_df: pl.DataFrame,
    database_url: str,
    batch_size: int,
) -> LoadStats:
    """Batched SQLite upsert compatible with SQLAlchemy's 32-char hex UUID storage."""
    db_path = _extract_sqlite_path(database_url)
    conn = sqlite3.connect(db_path)
    try:
        cur = conn.cursor()
        for chunk in _iter_slices(entities_df, batch_size):
            rows: list[tuple[Any, ...]] = [
                (
                    uuid.UUID(r["id"]).hex,
                    str(r["entity_type"]),
                    r["external_id"],
                    r["name"],
                    r["description"],
                    _fmt_dt_sqlite(r["occurred_at"]),
                    _fmt_dt_sqlite(r["ingested_at"]),
                    "ingested",
                )
                for r in chunk.iter_rows(named=True)
            ]
            cur.executemany(
                """
                INSERT INTO entity (
                    id, type, external_id, name, description,
                    occurred_at, ingested_at, origin
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?)
                ON CONFLICT(id) DO UPDATE SET
                    external_id = excluded.external_id,
                    name = excluded.name,
                    description = excluded.description,
                    occurred_at = excluded.occurred_at,
                    ingested_at = excluded.ingested_at
                WHERE entity.origin != 'manual'
                """,
                rows,
            )

        for chunk in _iter_slices(connections_df, batch_size):
            rows = [
                (
                    uuid.UUID(r["id"]).hex,
                    uuid.UUID(r["source_id"]).hex,
                    uuid.UUID(r["target_id"]).hex,
                    str(r["label"]),
                    r["description"],
                    _fmt_dt_sqlite(r["start_time"]),
                    _fmt_dt_sqlite(r["end_time"]),
                    "ingested",
                )
                for r in chunk.iter_rows(named=True)
            ]
            cur.executemany(
                """
                INSERT INTO connection (
                    id, source_id, target_id, label, description,
                    start_time, end_time, origin
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?)
                ON CONFLICT(id) DO UPDATE SET
                    description = excluded.description,
                    start_time = excluded.start_time,
                    end_time = excluded.end_time
                WHERE connection.origin != 'manual'
                """,
                rows,
            )

        for chunk in _iter_slices(sources_df, batch_size):
            rows = [
                (
                    uuid.UUID(r["id"]).hex,
                    str(r["target_type"]),
                    uuid.UUID(r["target_id"]).hex,
                    str(r["source_name"]),
                    r["external_id"],
                    r["url"],
                    r["title"],
                    r["revision_id"],
                    _fmt_dt_sqlite(r["fetched_at"]),
                )
                for r in chunk.iter_rows(named=True)
            ]
            cur.executemany(
                """
                INSERT INTO source_reference (
                    id, target_type, target_id, source_name,
                    external_id, url, title, revision_id, fetched_at
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
                ON CONFLICT(id) DO UPDATE SET
                    title = excluded.title,
                    revision_id = excluded.revision_id,
                    fetched_at = excluded.fetched_at
                """,
                rows,
            )

        conn.commit()
    finally:
        conn.close()

    return LoadStats(
        entities_loaded=entities_df.height,
        connections_loaded=connections_df.height,
        sources_loaded=sources_df.height,
    )


async def load_parquet_to_database(
    store: ParquetStore,
    database_url: str,
    *,
    batch_size: int = 5000,
) -> LoadStats:
    """Lazily scan deduplicated Parquet tables and bulk-upsert into Caatch's database."""
    entities_df = store.scan_entities().collect()
    connections_df = store.scan_connections().collect()
    sources_df = store.scan_sources().collect()

    if database_url.startswith(("sqlite:///", "sqlite+aiosqlite:///")):
        return _load_sqlite(
            entities_df, connections_df, sources_df, database_url, batch_size
        )

    if database_url.startswith(
        (
            "cockroachdb+asyncpg://",
            "cockroachdb://",
            "postgresql+asyncpg://",
            "postgresql://",
            "postgres://",
        )
    ):
        return await _load_postgres_or_cockroach(
            entities_df, connections_df, sources_df, database_url, batch_size
        )

    raise ValueError(f"Unsupported database URL scheme: {database_url}")
