"""High-throughput bulk loader from partitioned Parquet into CockroachDB/PostgreSQL or SQLite."""

import asyncio
import logging
import random
import sqlite3
import uuid
from dataclasses import dataclass
from datetime import UTC, datetime
from typing import Any

import asyncpg
import polars as pl

from caatch_pipelines.sources.gdelt import normalize_entity_name
from caatch_pipelines.state import SyncStateStore
from caatch_pipelines.storage import ParquetStore
from caatch_pipelines.transform import TransformedDataset

_logger = logging.getLogger("caatch_pipelines.loader")


async def _execute_with_retry(
    conn: asyncpg.Connection,
    sql: str,
    *args: Any,
    max_attempts: int = 5,
    base_delay: float = 0.15,
) -> str:
    """Execute a chunked SQL statement with exponential backoff on CockroachDB 40001 retries."""
    for attempt in range(1, max_attempts + 1):
        try:
            return str(await conn.execute(sql, *args))
        except (
            asyncpg.SerializationError,
            asyncpg.DeadlockDetectedError,
            asyncpg.PostgresError,
        ) as exc:
            sqlstate = getattr(exc, "sqlstate", None)
            if sqlstate not in {"40001", "40P01"} or attempt >= max_attempts:
                _logger.error(
                    "Loader SQL failed on attempt %d/%d (sqlstate=%s): %s",
                    attempt,
                    max_attempts,
                    sqlstate,
                    exc,
                    exc_info=True,
                )
                raise
            delay = min(3.0, base_delay * (2 ** (attempt - 1)))
            wait_s = delay + random.uniform(0.0, delay * 0.35)
            _logger.warning(
                "Loader CockroachDB retry %d/%d in %.2fs (sqlstate=%s): %s",
                attempt,
                max_attempts,
                wait_s,
                sqlstate,
                str(exc)[:180],
            )
            await asyncio.sleep(wait_s)
    raise RuntimeError("Exhausted DB retry attempts")  # pragma: no cover


@dataclass(frozen=True)
class LoadStats:
    """Row counts processed by a Parquet -> Database bulk load."""

    entities_loaded: int
    connections_loaded: int
    sources_loaded: int
    incremental: bool = False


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
    *,
    clear: bool = False,
) -> LoadStats:
    """Bulk-load via per-chunk UNNEST array UPSERTs (CockroachDB & Postgres best practice)."""
    dsn = _normalize_asyncpg_dsn(database_url)
    conn = await asyncpg.connect(dsn)
    try:
        if clear:
            async with conn.transaction():
                await conn.execute("DELETE FROM source_reference")
                await conn.execute("DELETE FROM connection")
                await conn.execute("DELETE FROM entity")

        # 1. Entities — skip any ID previously deduplicated into entity_alias
        alias_table_exists = await conn.fetchval(
            "SELECT to_regclass('entity_alias') IS NOT NULL"
        )
        entity_alias_guard = (
            "WHERE NOT EXISTS (SELECT 1 FROM entity_alias ea WHERE ea.alias_id = u.id)"
            if alias_table_exists
            else ""
        )
        has_is_journalist_col = bool(
            await conn.fetchval(
                """
                SELECT COUNT(*) = 1
                FROM information_schema.columns
                WHERE table_name = 'entity'
                  AND column_name = 'is_journalist'
                """
            )
        )
        for chunk in _iter_slices(entities_df, batch_size):
            ids = [uuid.UUID(v) for v in chunk["id"].to_list()]
            types = [str(v) for v in chunk["entity_type"].to_list()]
            ext_ids = chunk["external_id"].to_list()
            names = chunk["name"].to_list()
            descs = chunk["description"].to_list()
            urls = (
                chunk["url"].to_list()
                if "url" in chunk.columns
                else [None] * chunk.height
            )
            publishers = (
                chunk["publisher"].to_list()
                if "publisher" in chunk.columns
                else [None] * chunk.height
            )
            country_codes = chunk["country_code"].to_list()
            country_names = chunk["country_name"].to_list()
            regions = chunk["region"].to_list()
            cities = chunk["city"].to_list()
            latitudes = chunk["latitude"].to_list()
            longitudes = chunk["longitude"].to_list()
            place_kinds = chunk["place_kind"].to_list()
            occurred = [_to_naive_utc(v) for v in chunk["occurred_at"].to_list()]
            raw_ended = [_to_naive_utc(v) for v in chunk["ended_at"].to_list()]
            ended = [
                None if (o is not None and e is not None and e < o) else e
                for o, e in zip(occurred, raw_ended, strict=True)
            ]
            raw_published = (
                [_to_naive_utc(v) for v in chunk["published_at"].to_list()]
                if "published_at" in chunk.columns
                else [None] * chunk.height
            )
            source_updated = (
                [_to_naive_utc(v) for v in chunk["source_updated_at"].to_list()]
                if "source_updated_at" in chunk.columns
                else [None] * chunk.height
            )
            ingested = [_to_naive_utc(v) for v in chunk["ingested_at"].to_list()]
            published = [
                (p or o or ing) if t == "publication" else p
                for t, p, o, ing in zip(
                    types, raw_published, occurred, ingested, strict=True
                )
            ]
            occurred = [
                None if t == "publication" else o
                for t, o in zip(types, occurred, strict=True)
            ]
            is_journalists = (
                [bool(v) for v in chunk["is_journalist"].to_list()]
                if "is_journalist" in chunk.columns
                else [False] * chunk.height
            )

            if has_is_journalist_col:
                await _execute_with_retry(
                    conn,
                    f"""
                    INSERT INTO entity (
                        id, type, external_id, name, description, url, publisher,
                        country_code, country_name, region, city,
                        latitude, longitude, place_kind,
                        occurred_at, ended_at, published_at, source_updated_at,
                        ingested_at, is_journalist, origin
                    )
                    SELECT
                        u.id, u.type, u.external_id, u.name, u.description, u.url, u.publisher,
                        u.country_code, u.country_name, u.region, u.city,
                        u.latitude, u.longitude, u.place_kind,
                        u.occurred_at, u.ended_at, u.published_at, u.source_updated_at,
                        u.ingested_at, u.is_journalist, 'ingested'
                    FROM unnest(
                        $1::uuid[], $2::text[], $3::text[], $4::text[], $5::text[],
                        $6::text[], $7::text[],
                        $8::text[], $9::text[], $10::text[], $11::text[],
                        $12::float8[], $13::float8[], $14::text[],
                        $15::timestamp[], $16::timestamp[], $17::timestamp[],
                        $18::timestamp[], $19::timestamp[], $20::bool[]
                    ) AS u(
                        id, type, external_id, name, description, url, publisher,
                        country_code, country_name, region, city,
                        latitude, longitude, place_kind,
                        occurred_at, ended_at, published_at, source_updated_at,
                        ingested_at, is_journalist
                    )
                    {entity_alias_guard}
                    ON CONFLICT (id) DO UPDATE SET
                        external_id = EXCLUDED.external_id,
                        name = EXCLUDED.name,
                        description = COALESCE(EXCLUDED.description, entity.description),
                        url = COALESCE(EXCLUDED.url, entity.url),
                        publisher = COALESCE(EXCLUDED.publisher, entity.publisher),
                        country_code = COALESCE(entity.country_code, EXCLUDED.country_code),
                        country_name = COALESCE(entity.country_name, EXCLUDED.country_name),
                        region = COALESCE(entity.region, EXCLUDED.region),
                        city = COALESCE(entity.city, EXCLUDED.city),
                        latitude = COALESCE(entity.latitude, EXCLUDED.latitude),
                        longitude = COALESCE(entity.longitude, EXCLUDED.longitude),
                        place_kind = COALESCE(entity.place_kind, EXCLUDED.place_kind),
                        occurred_at = COALESCE(EXCLUDED.occurred_at, entity.occurred_at),
                        ended_at = COALESCE(EXCLUDED.ended_at, entity.ended_at),
                        published_at = COALESCE(EXCLUDED.published_at, entity.published_at),
                        source_updated_at = CASE
                            WHEN EXCLUDED.source_updated_at IS NOT NULL
                                AND (
                                    entity.source_updated_at IS NULL
                                    OR EXCLUDED.source_updated_at > entity.source_updated_at
                                )
                            THEN EXCLUDED.source_updated_at
                            WHEN EXCLUDED.ingested_at IS NOT NULL
                                AND entity.ingested_at IS NOT NULL
                                AND EXCLUDED.ingested_at > entity.ingested_at
                            THEN EXCLUDED.ingested_at
                            ELSE entity.source_updated_at
                        END,
                        ingested_at = COALESCE(entity.ingested_at, EXCLUDED.ingested_at),
                        is_journalist = (entity.is_journalist OR EXCLUDED.is_journalist)
                    WHERE entity.origin != 'manual'
                    """,
                    ids,
                    types,
                    ext_ids,
                    names,
                    descs,
                    urls,
                    publishers,
                    country_codes,
                    country_names,
                    regions,
                    cities,
                    latitudes,
                    longitudes,
                    place_kinds,
                    occurred,
                    ended,
                    published,
                    source_updated,
                    ingested,
                    is_journalists,
                )
            else:
                await _execute_with_retry(
                    conn,
                    f"""
                    INSERT INTO entity (
                        id, type, external_id, name, description, url, publisher,
                        country_code, country_name, region, city,
                        latitude, longitude, place_kind,
                        occurred_at, ended_at, published_at, source_updated_at,
                        ingested_at, origin
                    )
                    SELECT
                        u.id, u.type, u.external_id, u.name, u.description, u.url, u.publisher,
                        u.country_code, u.country_name, u.region, u.city,
                        u.latitude, u.longitude, u.place_kind,
                        u.occurred_at, u.ended_at, u.published_at, u.source_updated_at,
                        u.ingested_at, 'ingested'
                    FROM unnest(
                        $1::uuid[], $2::text[], $3::text[], $4::text[], $5::text[],
                        $6::text[], $7::text[],
                        $8::text[], $9::text[], $10::text[], $11::text[],
                        $12::float8[], $13::float8[], $14::text[],
                        $15::timestamp[], $16::timestamp[], $17::timestamp[],
                        $18::timestamp[], $19::timestamp[]
                    ) AS u(
                        id, type, external_id, name, description, url, publisher,
                        country_code, country_name, region, city,
                        latitude, longitude, place_kind,
                        occurred_at, ended_at, published_at, source_updated_at,
                        ingested_at
                    )
                    {entity_alias_guard}
                    ON CONFLICT (id) DO UPDATE SET
                        external_id = EXCLUDED.external_id,
                        name = EXCLUDED.name,
                        description = COALESCE(EXCLUDED.description, entity.description),
                        url = COALESCE(EXCLUDED.url, entity.url),
                        publisher = COALESCE(EXCLUDED.publisher, entity.publisher),
                        country_code = COALESCE(entity.country_code, EXCLUDED.country_code),
                        country_name = COALESCE(entity.country_name, EXCLUDED.country_name),
                        region = COALESCE(entity.region, EXCLUDED.region),
                        city = COALESCE(entity.city, EXCLUDED.city),
                        latitude = COALESCE(entity.latitude, EXCLUDED.latitude),
                        longitude = COALESCE(entity.longitude, EXCLUDED.longitude),
                        place_kind = COALESCE(entity.place_kind, EXCLUDED.place_kind),
                        occurred_at = COALESCE(EXCLUDED.occurred_at, entity.occurred_at),
                        ended_at = COALESCE(EXCLUDED.ended_at, entity.ended_at),
                        published_at = COALESCE(EXCLUDED.published_at, entity.published_at),
                        source_updated_at = CASE
                            WHEN EXCLUDED.source_updated_at IS NOT NULL
                                AND (
                                    entity.source_updated_at IS NULL
                                    OR EXCLUDED.source_updated_at > entity.source_updated_at
                                )
                            THEN EXCLUDED.source_updated_at
                            WHEN EXCLUDED.ingested_at IS NOT NULL
                                AND entity.ingested_at IS NOT NULL
                                AND EXCLUDED.ingested_at > entity.ingested_at
                            THEN EXCLUDED.ingested_at
                            ELSE entity.source_updated_at
                        END,
                        ingested_at = COALESCE(entity.ingested_at, EXCLUDED.ingested_at)
                    WHERE entity.origin != 'manual'
                    """,
                    ids,
                    types,
                    ext_ids,
                    names,
                    descs,
                    urls,
                    publishers,
                    country_codes,
                    country_names,
                    regions,
                    cities,
                    latitudes,
                    longitudes,
                    place_kinds,
                    occurred,
                    ended,
                    published,
                    source_updated,
                    ingested,
                )

        # 2. Connections — redirect endpoints through entity_alias when present,
        # and populate denormalized source_type/target_type/effective_at if present.
        has_denorm_cols = bool(
            await conn.fetchval(
                """
                SELECT COUNT(*) = 3
                FROM information_schema.columns
                WHERE table_name = 'connection'
                  AND column_name IN ('source_type', 'target_type', 'effective_at')
                """
            )
        )
        if alias_table_exists and has_denorm_cols:
            conn_sql = """
            INSERT INTO connection (
                id, source_id, target_id, source_type, target_type,
                effective_at, label, description,
                start_time, end_time, origin
            )
            SELECT
                u.id,
                e_src.id AS resolved_source_id,
                e_dst.id AS resolved_target_id,
                e_src.type AS source_type,
                e_dst.type AS target_type,
                COALESCE(u.start_time, e_dst.occurred_at, e_src.occurred_at) AS effective_at,
                u.label, u.description,
                u.start_time, u.end_time, 'ingested'
            FROM unnest(
                $1::uuid[], $2::uuid[], $3::uuid[], $4::text[],
                $5::text[], $6::timestamp[], $7::timestamp[]
            ) AS u(id, source_id, target_id, label, description, start_time, end_time)
            LEFT JOIN entity_alias ea_src ON ea_src.alias_id = u.source_id
            LEFT JOIN entity_alias ea_dst ON ea_dst.alias_id = u.target_id
            JOIN entity e_src ON e_src.id = COALESCE(ea_src.canonical_id, u.source_id)
            JOIN entity e_dst ON e_dst.id = COALESCE(ea_dst.canonical_id, u.target_id)
            WHERE e_src.id != e_dst.id
            ON CONFLICT (id) DO UPDATE SET
                source_id = EXCLUDED.source_id,
                target_id = EXCLUDED.target_id,
                source_type = EXCLUDED.source_type,
                target_type = EXCLUDED.target_type,
                effective_at = COALESCE(EXCLUDED.effective_at, connection.effective_at),
                description = EXCLUDED.description,
                start_time = EXCLUDED.start_time,
                end_time = EXCLUDED.end_time
            WHERE connection.origin != 'manual'
            """
        elif has_denorm_cols:
            conn_sql = """
            INSERT INTO connection (
                id, source_id, target_id, source_type, target_type,
                effective_at, label, description,
                start_time, end_time, origin
            )
            SELECT
                u.id, e_src.id, e_dst.id, e_src.type, e_dst.type,
                COALESCE(u.start_time, e_dst.occurred_at, e_src.occurred_at),
                u.label, u.description,
                u.start_time, u.end_time, 'ingested'
            FROM unnest(
                $1::uuid[], $2::uuid[], $3::uuid[], $4::text[],
                $5::text[], $6::timestamp[], $7::timestamp[]
            ) AS u(id, source_id, target_id, label, description, start_time, end_time)
            JOIN entity e_src ON e_src.id = u.source_id
            JOIN entity e_dst ON e_dst.id = u.target_id
            WHERE e_src.id != e_dst.id
            ON CONFLICT (id) DO UPDATE SET
                source_type = EXCLUDED.source_type,
                target_type = EXCLUDED.target_type,
                effective_at = COALESCE(EXCLUDED.effective_at, connection.effective_at),
                description = EXCLUDED.description,
                start_time = EXCLUDED.start_time,
                end_time = EXCLUDED.end_time
            WHERE connection.origin != 'manual'
            """
        elif alias_table_exists:
            conn_sql = """
            INSERT INTO connection (
                id, source_id, target_id, label, description,
                start_time, end_time, origin
            )
            SELECT
                u.id,
                COALESCE(ea_src.canonical_id, u.source_id) AS resolved_source_id,
                COALESCE(ea_dst.canonical_id, u.target_id) AS resolved_target_id,
                u.label, u.description,
                u.start_time, u.end_time, 'ingested'
            FROM unnest(
                $1::uuid[], $2::uuid[], $3::uuid[], $4::text[],
                $5::text[], $6::timestamp[], $7::timestamp[]
            ) AS u(id, source_id, target_id, label, description, start_time, end_time)
            LEFT JOIN entity_alias ea_src ON ea_src.alias_id = u.source_id
            LEFT JOIN entity_alias ea_dst ON ea_dst.alias_id = u.target_id
            WHERE COALESCE(ea_src.canonical_id, u.source_id)
                  != COALESCE(ea_dst.canonical_id, u.target_id)
              AND EXISTS (
                  SELECT 1 FROM entity e
                  WHERE e.id = COALESCE(ea_src.canonical_id, u.source_id)
              )
              AND EXISTS (
                  SELECT 1 FROM entity e
                  WHERE e.id = COALESCE(ea_dst.canonical_id, u.target_id)
              )
            ON CONFLICT (id) DO UPDATE SET
                source_id = EXCLUDED.source_id,
                target_id = EXCLUDED.target_id,
                description = EXCLUDED.description,
                start_time = EXCLUDED.start_time,
                end_time = EXCLUDED.end_time
            WHERE connection.origin != 'manual'
            """
        else:
            conn_sql = """
            INSERT INTO connection (
                id, source_id, target_id, label, description,
                start_time, end_time, origin
            )
            SELECT
                u.id, u.source_id, u.target_id, u.label, u.description,
                u.start_time, u.end_time, 'ingested'
            FROM unnest(
                $1::uuid[], $2::uuid[], $3::uuid[], $4::text[],
                $5::text[], $6::timestamp[], $7::timestamp[]
            ) AS u(id, source_id, target_id, label, description, start_time, end_time)
            WHERE EXISTS (SELECT 1 FROM entity e WHERE e.id = u.source_id)
              AND EXISTS (SELECT 1 FROM entity e WHERE e.id = u.target_id)
            ON CONFLICT (id) DO UPDATE SET
                description = EXCLUDED.description,
                start_time = EXCLUDED.start_time,
                end_time = EXCLUDED.end_time
            WHERE connection.origin != 'manual'
            """
        for chunk in _iter_slices(connections_df, batch_size):
            ids = [uuid.UUID(v) for v in chunk["id"].to_list()]
            src_ids = [uuid.UUID(v) for v in chunk["source_id"].to_list()]
            dst_ids = [uuid.UUID(v) for v in chunk["target_id"].to_list()]
            labels = [str(v) for v in chunk["label"].to_list()]
            descs = chunk["description"].to_list()
            starts = [_to_naive_utc(v) for v in chunk["start_time"].to_list()]
            ends = [_to_naive_utc(v) for v in chunk["end_time"].to_list()]

            await _execute_with_retry(
                conn,
                conn_sql,
                ids,
                src_ids,
                dst_ids,
                labels,
                descs,
                starts,
                ends,
            )

        # 3. Source references (provenance) — redirect entity targets via entity_alias
        src_sql = (
            """
            INSERT INTO source_reference (
                id, target_type, target_id, source_name,
                external_id, url, title, revision_id,
                published_at, source_updated_at, fetched_at
            )
            SELECT
                u.id,
                u.target_type,
                CASE
                    WHEN u.target_type = 'connection' THEN u.target_id
                    ELSE COALESCE(ea.canonical_id, u.target_id)
                END,
                u.source_name,
                u.external_id, u.url, u.title, u.revision_id,
                u.published_at, u.source_updated_at, u.fetched_at
            FROM unnest(
                $1::uuid[], $2::text[], $3::uuid[], $4::text[],
                $5::text[], $6::text[], $7::text[], $8::text[],
                $9::timestamp[], $10::timestamp[], $11::timestamp[]
            ) AS u(
                id, target_type, target_id, source_name, external_id,
                url, title, revision_id, published_at, source_updated_at, fetched_at
            )
            LEFT JOIN entity_alias ea
                ON u.target_type != 'connection' AND ea.alias_id = u.target_id
            ON CONFLICT (id) DO UPDATE SET
                target_id = EXCLUDED.target_id,
                title = EXCLUDED.title,
                revision_id = COALESCE(EXCLUDED.revision_id, source_reference.revision_id),
                published_at = COALESCE(source_reference.published_at, EXCLUDED.published_at),
                source_updated_at = CASE
                    WHEN EXCLUDED.source_updated_at IS NOT NULL
                        AND (
                            source_reference.source_updated_at IS NULL
                            OR EXCLUDED.source_updated_at > source_reference.source_updated_at
                        )
                    THEN EXCLUDED.source_updated_at
                    WHEN EXCLUDED.fetched_at > source_reference.fetched_at
                    THEN EXCLUDED.fetched_at
                    ELSE source_reference.source_updated_at
                END,
                fetched_at = source_reference.fetched_at
            """
            if alias_table_exists
            else """
            INSERT INTO source_reference (
                id, target_type, target_id, source_name,
                external_id, url, title, revision_id,
                published_at, source_updated_at, fetched_at
            )
            SELECT
                u.id, u.target_type, u.target_id, u.source_name,
                u.external_id, u.url, u.title, u.revision_id,
                u.published_at, u.source_updated_at, u.fetched_at
            FROM unnest(
                $1::uuid[], $2::text[], $3::uuid[], $4::text[],
                $5::text[], $6::text[], $7::text[], $8::text[],
                $9::timestamp[], $10::timestamp[], $11::timestamp[]
            ) AS u(
                id, target_type, target_id, source_name, external_id,
                url, title, revision_id, published_at, source_updated_at, fetched_at
            )
            ON CONFLICT (id) DO UPDATE SET
                title = EXCLUDED.title,
                revision_id = COALESCE(EXCLUDED.revision_id, source_reference.revision_id),
                published_at = COALESCE(source_reference.published_at, EXCLUDED.published_at),
                source_updated_at = CASE
                    WHEN EXCLUDED.source_updated_at IS NOT NULL
                        AND (
                            source_reference.source_updated_at IS NULL
                            OR EXCLUDED.source_updated_at > source_reference.source_updated_at
                        )
                    THEN EXCLUDED.source_updated_at
                    WHEN EXCLUDED.fetched_at > source_reference.fetched_at
                    THEN EXCLUDED.fetched_at
                    ELSE source_reference.source_updated_at
                END,
                fetched_at = source_reference.fetched_at
            """
        )
        for chunk in _iter_slices(sources_df, batch_size):
            ids = [uuid.UUID(v) for v in chunk["id"].to_list()]
            target_types = [str(v) for v in chunk["target_type"].to_list()]
            target_ids = [uuid.UUID(v) for v in chunk["target_id"].to_list()]
            source_names = [str(v) for v in chunk["source_name"].to_list()]
            ext_ids = chunk["external_id"].to_list()
            urls = chunk["url"].to_list()
            titles = chunk["title"].to_list()
            revs = chunk["revision_id"].to_list()
            published = (
                [_to_naive_utc(v) for v in chunk["published_at"].to_list()]
                if "published_at" in chunk.columns
                else [None] * chunk.height
            )
            source_updated = (
                [_to_naive_utc(v) for v in chunk["source_updated_at"].to_list()]
                if "source_updated_at" in chunk.columns
                else [None] * chunk.height
            )
            fetched = [_to_naive_utc(v) for v in chunk["fetched_at"].to_list()]

            await _execute_with_retry(
                conn,
                src_sql,
                ids,
                target_types,
                target_ids,
                source_names,
                ext_ids,
                urls,
                titles,
                revs,
                published,
                source_updated,
                fetched,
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
    *,
    clear: bool = False,
) -> LoadStats:
    """Batched SQLite upsert compatible with SQLAlchemy's 32-char hex UUID storage."""
    db_path = _extract_sqlite_path(database_url)
    conn = sqlite3.connect(db_path)
    try:
        cur = conn.cursor()
        if clear:
            cur.execute("DELETE FROM source_reference")
            cur.execute("DELETE FROM connection")
            cur.execute("DELETE FROM entity")

        alias_map: dict[str, str] = {}
        has_alias_tbl = (
            cur.execute(
                "SELECT 1 FROM sqlite_master WHERE type='table' AND name='entity_alias'"
            ).fetchone()
            is not None
        )
        if has_alias_tbl:
            for a_id, c_id in cur.execute(
                "SELECT alias_id, canonical_id FROM entity_alias"
            ).fetchall():
                alias_map[uuid.UUID(str(a_id)).hex] = uuid.UUID(str(c_id)).hex

        for chunk in _iter_slices(entities_df, batch_size):
            rows: list[tuple[Any, ...]] = []
            for r in chunk.iter_rows(named=True):
                eid_hex = uuid.UUID(r["id"]).hex
                if eid_hex in alias_map:
                    continue
                rows.append(
                    (
                        eid_hex,
                        str(r["entity_type"]),
                        r["external_id"],
                        r["name"],
                        r["description"],
                        r.get("url"),
                        r.get("publisher"),
                        r["country_code"],
                        r["country_name"],
                        r["region"],
                        r["city"],
                        r["latitude"],
                        r["longitude"],
                        r["place_kind"],
                        _fmt_dt_sqlite(r["occurred_at"]),
                        _fmt_dt_sqlite(r["ended_at"]),
                        _fmt_dt_sqlite(r.get("published_at")),
                        _fmt_dt_sqlite(r.get("source_updated_at")),
                        _fmt_dt_sqlite(r["ingested_at"]),
                        "ingested",
                    )
                )
            if not rows:
                continue
            cur.executemany(
                """
                INSERT INTO entity (
                    id, type, external_id, name, description, url, publisher,
                    country_code, country_name, region, city,
                    latitude, longitude, place_kind,
                    occurred_at, ended_at, published_at, source_updated_at,
                    ingested_at, origin
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                ON CONFLICT(id) DO UPDATE SET
                    external_id = excluded.external_id,
                    name = excluded.name,
                    description = COALESCE(excluded.description, entity.description),
                    url = COALESCE(excluded.url, entity.url),
                    publisher = COALESCE(excluded.publisher, entity.publisher),
                    country_code = COALESCE(entity.country_code, excluded.country_code),
                    country_name = COALESCE(entity.country_name, excluded.country_name),
                    region = COALESCE(entity.region, excluded.region),
                    city = COALESCE(entity.city, excluded.city),
                    latitude = COALESCE(entity.latitude, excluded.latitude),
                    longitude = COALESCE(entity.longitude, excluded.longitude),
                    place_kind = COALESCE(entity.place_kind, excluded.place_kind),
                    occurred_at = COALESCE(excluded.occurred_at, entity.occurred_at),
                    ended_at = COALESCE(excluded.ended_at, entity.ended_at),
                    published_at = COALESCE(excluded.published_at, entity.published_at),
                    source_updated_at = CASE
                        WHEN excluded.source_updated_at IS NOT NULL
                            AND (
                                entity.source_updated_at IS NULL
                                OR excluded.source_updated_at > entity.source_updated_at
                            )
                        THEN excluded.source_updated_at
                        WHEN excluded.ingested_at IS NOT NULL
                            AND entity.ingested_at IS NOT NULL
                            AND excluded.ingested_at > entity.ingested_at
                        THEN excluded.ingested_at
                        ELSE entity.source_updated_at
                    END,
                    ingested_at = COALESCE(entity.ingested_at, excluded.ingested_at)
                WHERE entity.origin != 'manual'
                """,
                rows,
            )

        conn_cols = {
            row[1] for row in cur.execute("PRAGMA table_info(connection)").fetchall()
        }
        has_denorm_sqlite = {"source_type", "target_type", "effective_at"}.issubset(
            conn_cols
        )
        entity_meta: dict[str, tuple[str, str | None]] = {}
        if has_denorm_sqlite:
            for e_id, e_type, e_occ in cur.execute(
                "SELECT id, type, occurred_at FROM entity"
            ).fetchall():
                entity_meta[uuid.UUID(str(e_id)).hex] = (
                    str(e_type),
                    str(e_occ) if e_occ is not None else None,
                )

        for chunk in _iter_slices(connections_df, batch_size):
            rows = []
            for r in chunk.iter_rows(named=True):
                src_hex = uuid.UUID(r["source_id"]).hex
                dst_hex = uuid.UUID(r["target_id"]).hex
                src_hex = alias_map.get(src_hex, src_hex)
                dst_hex = alias_map.get(dst_hex, dst_hex)
                if src_hex == dst_hex:
                    continue
                start_str = _fmt_dt_sqlite(r["start_time"])
                end_str = _fmt_dt_sqlite(r["end_time"])
                if has_denorm_sqlite:
                    src_meta = entity_meta.get(src_hex)
                    dst_meta = entity_meta.get(dst_hex)
                    src_type = src_meta[0] if src_meta else None
                    dst_type = dst_meta[0] if dst_meta else None
                    eff_at = (
                        start_str
                        or (dst_meta[1] if dst_meta else None)
                        or (src_meta[1] if src_meta else None)
                    )
                    rows.append(
                        (
                            uuid.UUID(r["id"]).hex,
                            src_hex,
                            dst_hex,
                            src_type,
                            dst_type,
                            eff_at,
                            str(r["label"]),
                            r["description"],
                            start_str,
                            end_str,
                            "ingested",
                        )
                    )
                else:
                    rows.append(
                        (
                            uuid.UUID(r["id"]).hex,
                            src_hex,
                            dst_hex,
                            str(r["label"]),
                            r["description"],
                            start_str,
                            end_str,
                            "ingested",
                        )
                    )
            if not rows:
                continue
            if has_denorm_sqlite:
                cur.executemany(
                    """
                    INSERT INTO connection (
                        id, source_id, target_id, source_type, target_type,
                        effective_at, label, description,
                        start_time, end_time, origin
                    ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                    ON CONFLICT(id) DO UPDATE SET
                        source_id = excluded.source_id,
                        target_id = excluded.target_id,
                        source_type = excluded.source_type,
                        target_type = excluded.target_type,
                        effective_at = COALESCE(excluded.effective_at, connection.effective_at),
                        description = excluded.description,
                        start_time = excluded.start_time,
                        end_time = excluded.end_time
                    WHERE connection.origin != 'manual'
                    """,
                    rows,
                )
            else:
                cur.executemany(
                    """
                    INSERT INTO connection (
                        id, source_id, target_id, label, description,
                        start_time, end_time, origin
                    ) VALUES (?, ?, ?, ?, ?, ?, ?, ?)
                    ON CONFLICT(id) DO UPDATE SET
                        source_id = excluded.source_id,
                        target_id = excluded.target_id,
                        description = excluded.description,
                        start_time = excluded.start_time,
                        end_time = excluded.end_time
                    WHERE connection.origin != 'manual'
                    """,
                    rows,
                )

        for chunk in _iter_slices(sources_df, batch_size):
            rows = []
            for r in chunk.iter_rows(named=True):
                t_type = str(r["target_type"])
                t_hex = uuid.UUID(r["target_id"]).hex
                if t_type != "connection":
                    t_hex = alias_map.get(t_hex, t_hex)
                rows.append(
                    (
                        uuid.UUID(r["id"]).hex,
                        t_type,
                        t_hex,
                        str(r["source_name"]),
                        r["external_id"],
                        r["url"],
                        r["title"],
                        r["revision_id"],
                        _fmt_dt_sqlite(r.get("published_at")),
                        _fmt_dt_sqlite(r.get("source_updated_at")),
                        _fmt_dt_sqlite(r["fetched_at"]),
                    )
                )
            cur.executemany(
                """
                INSERT INTO source_reference (
                    id, target_type, target_id, source_name,
                    external_id, url, title, revision_id,
                    published_at, source_updated_at, fetched_at
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                ON CONFLICT(id) DO UPDATE SET
                    target_id = excluded.target_id,
                    title = excluded.title,
                    revision_id = COALESCE(excluded.revision_id, source_reference.revision_id),
                    published_at = COALESCE(source_reference.published_at, excluded.published_at),
                    source_updated_at = CASE
                        WHEN excluded.source_updated_at IS NOT NULL
                            AND (
                                source_reference.source_updated_at IS NULL
                                OR excluded.source_updated_at > source_reference.source_updated_at
                            )
                        THEN excluded.source_updated_at
                        WHEN excluded.fetched_at > source_reference.fetched_at
                        THEN excluded.fetched_at
                        ELSE source_reference.source_updated_at
                    END,
                    fetched_at = source_reference.fetched_at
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


async def fetch_existing_entity_name_index(
    database_url: str,
) -> dict[tuple[str, str], str]:
    """Fetch (entity_type, normalized_name) -> canonical entity_id from DB for cross-source linking."""
    index: dict[tuple[str, str], str] = {}
    if database_url.startswith(("sqlite:///", "sqlite+aiosqlite:///")):
        db_path = _extract_sqlite_path(database_url)
        conn_sq = sqlite3.connect(db_path)
        try:
            rows = conn_sq.execute(
                "SELECT id, type, name FROM entity ORDER BY CASE WHEN external_id LIKE 'Q%' THEN 0 ELSE 1 END, id"
            ).fetchall()
            for eid_hex, etype, name in rows:
                norm = normalize_entity_name(str(name))
                if norm:
                    index.setdefault((str(etype), norm), str(uuid.UUID(str(eid_hex))))
        finally:
            conn_sq.close()
        return index

    if database_url.startswith(
        (
            "cockroachdb+asyncpg://",
            "cockroachdb://",
            "postgresql+asyncpg://",
            "postgresql://",
            "postgres://",
        )
    ):
        dsn = _normalize_asyncpg_dsn(database_url)
        conn = await asyncpg.connect(dsn)
        try:
            records = await conn.fetch(
                "SELECT id, type, name FROM entity ORDER BY CASE WHEN external_id LIKE 'Q%' THEN 0 ELSE 1 END, id"
            )
            for rec in records:
                norm = normalize_entity_name(str(rec["name"]))
                if norm:
                    index.setdefault((str(rec["type"]), norm), str(rec["id"]))
        finally:
            await conn.close()
        return index

    return index


async def load_dataset_to_database(
    dataset: TransformedDataset,
    database_url: str,
    *,
    batch_size: int = 2000,
    clear: bool = False,
) -> LoadStats:
    """Directly upsert an in-memory TransformedDataset micro-batch into the database."""
    if (
        not clear
        and dataset.entities.height == 0
        and dataset.connections.height == 0
        and dataset.sources.height == 0
    ):
        return LoadStats(0, 0, 0, incremental=True)

    if database_url.startswith(("sqlite:///", "sqlite+aiosqlite:///")):
        stats = _load_sqlite(
            dataset.entities,
            dataset.connections,
            dataset.sources,
            database_url,
            batch_size,
            clear=clear,
        )
    elif database_url.startswith(
        (
            "cockroachdb+asyncpg://",
            "cockroachdb://",
            "postgresql+asyncpg://",
            "postgresql://",
            "postgres://",
        )
    ):
        stats = await _load_postgres_or_cockroach(
            dataset.entities,
            dataset.connections,
            dataset.sources,
            database_url,
            batch_size,
            clear=clear,
        )
    else:
        raise ValueError(f"Unsupported database URL scheme: {database_url}")

    return LoadStats(
        entities_loaded=stats.entities_loaded,
        connections_loaded=stats.connections_loaded,
        sources_loaded=stats.sources_loaded,
        incremental=True,
    )


async def load_parquet_to_database(
    store: ParquetStore,
    database_url: str,
    *,
    batch_size: int = 5000,
    incremental: bool = True,
    clear: bool = False,
) -> LoadStats:
    """Lazily scan Parquet tables and bulk-upsert into Caatch's database.

    When `incremental=True` and `clear=False`, uses the persisted DB load watermark
    with Polars partition pruning (`ingest_date >= watermark.date()`) to upsert only
    rows added or updated since the previous load.
    """
    sync_state = SyncStateStore(store.state_dir)
    watermark = (
        None
        if (clear or not incremental)
        else sync_state.get_db_load_watermark(database_url)
    )
    load_started_at = datetime.now(UTC)

    entities_lf = store.scan_entities()
    connections_lf = store.scan_connections()
    sources_lf = store.scan_sources()

    if watermark is not None:
        wm_date = watermark.date()
        entities_lf = entities_lf.filter(
            (pl.col("ingest_date") >= wm_date) & (pl.col("updated_at") > watermark)
        )
        connections_lf = connections_lf.filter(
            (pl.col("ingest_date") >= wm_date) & (pl.col("updated_at") > watermark)
        )
        sources_lf = sources_lf.filter(
            (pl.col("ingest_date") >= wm_date) & (pl.col("fetched_at") > watermark)
        )

    entities_df = entities_lf.collect()
    connections_df = connections_lf.collect()
    sources_df = sources_lf.collect()

    if (
        not clear
        and entities_df.height == 0
        and connections_df.height == 0
        and sources_df.height == 0
    ):
        return LoadStats(
            entities_loaded=0,
            connections_loaded=0,
            sources_loaded=0,
            incremental=watermark is not None,
        )

    if database_url.startswith(("sqlite:///", "sqlite+aiosqlite:///")):
        stats = _load_sqlite(
            entities_df,
            connections_df,
            sources_df,
            database_url,
            batch_size,
            clear=clear,
        )
    elif database_url.startswith(
        (
            "cockroachdb+asyncpg://",
            "cockroachdb://",
            "postgresql+asyncpg://",
            "postgresql://",
            "postgres://",
        )
    ):
        stats = await _load_postgres_or_cockroach(
            entities_df,
            connections_df,
            sources_df,
            database_url,
            batch_size,
            clear=clear,
        )
    else:
        raise ValueError(f"Unsupported database URL scheme: {database_url}")

    timestamps: list[datetime] = []
    if entities_df.height > 0:
        max_e = entities_df["updated_at"].max()
        if isinstance(max_e, datetime):
            timestamps.append(max_e)
    if connections_df.height > 0:
        max_c = connections_df["updated_at"].max()
        if isinstance(max_c, datetime):
            timestamps.append(max_c)
    if sources_df.height > 0:
        max_s = sources_df["fetched_at"].max()
        if isinstance(max_s, datetime):
            timestamps.append(max_s)

    new_watermark = max(timestamps) if timestamps else load_started_at
    sync_state.set_db_load_watermark(database_url, new_watermark)
    return LoadStats(
        entities_loaded=stats.entities_loaded,
        connections_loaded=stats.connections_loaded,
        sources_loaded=stats.sources_loaded,
        incremental=watermark is not None,
    )
