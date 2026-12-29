"""Tests for the Parquet -> Database bulk loader and manual-edit preservation."""

import sqlite3
import uuid
from datetime import UTC, datetime
from pathlib import Path

import pytest

from caatch_pipelines.ids import entity_uuid
from caatch_pipelines.loader import load_parquet_to_database
from caatch_pipelines.storage import ParquetStore
from caatch_pipelines.transform import transform_wikidata_snapshot
from tests.test_transform import _sample_raw_entities


def _init_sqlite_schema(db_path: Path) -> None:
    conn = sqlite3.connect(db_path)
    try:
        conn.executescript(
            """
            CREATE TABLE entity (
                id TEXT PRIMARY KEY,
                type TEXT NOT NULL,
                external_id TEXT,
                name TEXT NOT NULL,
                description TEXT,
                url TEXT,
                publisher TEXT,
                country_code TEXT,
                country_name TEXT,
                region TEXT,
                city TEXT,
                latitude REAL,
                longitude REAL,
                place_kind TEXT,
                occurred_at TEXT,
                ended_at TEXT,
                published_at TEXT,
                source_updated_at TEXT,
                ingested_at TEXT,
                origin TEXT NOT NULL DEFAULT 'manual'
            );
            CREATE TABLE connection (
                id TEXT PRIMARY KEY,
                source_id TEXT NOT NULL,
                target_id TEXT NOT NULL,
                label TEXT NOT NULL,
                description TEXT,
                start_time TEXT,
                end_time TEXT,
                origin TEXT NOT NULL DEFAULT 'manual'
            );
            CREATE TABLE source_reference (
                id TEXT PRIMARY KEY,
                target_type TEXT NOT NULL,
                target_id TEXT NOT NULL,
                source_name TEXT NOT NULL,
                external_id TEXT NOT NULL,
                url TEXT NOT NULL,
                title TEXT,
                revision_id TEXT,
                published_at TEXT,
                source_updated_at TEXT,
                fetched_at TEXT NOT NULL
            );
            """
        )
        conn.commit()
    finally:
        conn.close()


@pytest.mark.asyncio
async def test_bulk_load_to_sqlite_and_preserve_manual_edits(tmp_path: Path) -> None:
    store = ParquetStore(tmp_path / "data")
    db_path = tmp_path / "caatch.sqlite"
    _init_sqlite_schema(db_path)
    db_url = f"sqlite:///{db_path}"

    raw = _sample_raw_entities()
    t1 = datetime(2026, 6, 1, 12, 0, tzinfo=UTC)
    ds1 = transform_wikidata_snapshot(raw, fetched_at=t1)
    store.append_batch(ds1, run_id="load-1")

    stats = await load_parquet_to_database(store, db_url, batch_size=2)
    assert stats.entities_loaded == 5
    assert stats.connections_loaded == 5
    assert stats.sources_loaded == ds1.sources.height

    # Simulate a user manually editing Yalta Conference in the Caatch UI
    yalta_hex = uuid.UUID(entity_uuid("wikidata", "Q161227")).hex
    churchill_hex = uuid.UUID(entity_uuid("wikidata", "Q8016")).hex
    conn = sqlite3.connect(db_path)
    conn.execute(
        "UPDATE entity SET description = 'User custom note', origin = 'manual' WHERE id = ?",
        (yalta_hex,),
    )
    conn.commit()
    conn.close()

    # Ingest updated upstream descriptions for both Yalta and Churchill
    raw["Q161227"]["descriptions"]["en"]["value"] = "Upstream Yalta overwrite attempt"
    raw["Q8016"]["descriptions"]["en"]["value"] = "Updated upstream Churchill bio"
    t2 = datetime(2026, 6, 1, 13, 0, tzinfo=UTC)
    ds2 = transform_wikidata_snapshot(raw, fetched_at=t2)
    store.append_batch(ds2, run_id="load-2")

    await load_parquet_to_database(store, db_url, batch_size=2)

    conn = sqlite3.connect(db_path)
    yalta_desc, yalta_origin = conn.execute(
        "SELECT description, origin FROM entity WHERE id = ?", (yalta_hex,)
    ).fetchone()
    churchill_desc, churchill_origin, churchill_upd = conn.execute(
        "SELECT description, origin, source_updated_at FROM entity WHERE id = ?",
        (churchill_hex,),
    ).fetchone()
    src_fetched, src_updated = conn.execute(
        "SELECT fetched_at, source_updated_at FROM source_reference WHERE target_id = ? AND source_name = 'wikidata'",
        (churchill_hex,),
    ).fetchone()
    conn.close()

    # Manual edit on Yalta must be preserved; ingested Churchill must be updated & tracked
    assert yalta_desc == "User custom note"
    assert yalta_origin == "manual"
    assert churchill_desc == "Updated upstream Churchill bio"
    assert churchill_origin == "ingested"
    assert churchill_upd is not None
    # Source reference preserves original fetched_at and records post-ingestion update timestamp
    assert src_fetched.startswith("2026-06-01 12:00:00")
    assert src_updated is not None
    assert src_updated.startswith("2026-06-01 13:00:00")

    # Running incremental load again with no newer Parquet updates loads 0 rows
    noop_stats = await load_parquet_to_database(store, db_url, incremental=True)
    assert noop_stats.incremental is True
    assert noop_stats.entities_loaded == 0
    assert noop_stats.connections_loaded == 0
    assert noop_stats.sources_loaded == 0


@pytest.mark.asyncio
async def test_loader_respects_entity_alias_and_redirects_edges(tmp_path: Path) -> None:
    store = ParquetStore(tmp_path / "data")
    db_path = tmp_path / "caatch_alias.sqlite"
    _init_sqlite_schema(db_path)
    db_url = f"sqlite:///{db_path}"

    raw = _sample_raw_entities()
    t1 = datetime(2026, 6, 1, 12, 0, tzinfo=UTC)
    ds1 = transform_wikidata_snapshot(raw, fetched_at=t1)
    store.append_batch(ds1, run_id="alias-1")

    # Simulate deduplication: Q8016 (Churchill) was merged into Q8007 (FDR)
    churchill_id = entity_uuid("wikidata", "Q8016")
    fdr_id = entity_uuid("wikidata", "Q8007")
    conn = sqlite3.connect(db_path)
    conn.execute(
        """
        CREATE TABLE entity_alias (
            alias_id TEXT PRIMARY KEY,
            canonical_id TEXT NOT NULL,
            entity_type TEXT NOT NULL,
            reason TEXT NOT NULL
        )
        """
    )
    conn.execute(
        "INSERT INTO entity_alias VALUES (?, ?, 'person', 'dedup_merge')",
        (uuid.UUID(churchill_id).hex, uuid.UUID(fdr_id).hex),
    )
    conn.commit()
    conn.close()

    await load_parquet_to_database(store, db_url, batch_size=2, incremental=False)

    conn = sqlite3.connect(db_path)
    churchill_row = conn.execute(
        "SELECT id FROM entity WHERE id = ?", (uuid.UUID(churchill_id).hex,)
    ).fetchone()
    assert churchill_row is None, (
        "Aliased duplicate entity must never resurrect on load"
    )

    # Connections that originally had Churchill as source must now point to FDR
    churchill_conns = conn.execute(
        "SELECT count(*) FROM connection WHERE source_id = ? OR target_id = ?",
        (uuid.UUID(churchill_id).hex, uuid.UUID(churchill_id).hex),
    ).fetchone()[0]
    assert churchill_conns == 0

    fdr_conns = conn.execute(
        "SELECT count(*) FROM connection WHERE source_id = ? OR target_id = ?",
        (uuid.UUID(fdr_id).hex, uuid.UUID(fdr_id).hex),
    ).fetchone()[0]
    assert fdr_conns >= 2

    # Source references for Churchill must be redirected to FDR
    churchill_srcs = conn.execute(
        "SELECT count(*) FROM source_reference WHERE target_id = ?",
        (uuid.UUID(churchill_id).hex,),
    ).fetchone()[0]
    assert churchill_srcs == 0
    conn.close()


@pytest.mark.asyncio
async def test_loader_populates_denormalized_connection_columns(tmp_path: Path) -> None:
    store = ParquetStore(tmp_path / "data")
    db_path = tmp_path / "caatch_denorm.sqlite"
    _init_sqlite_schema(db_path)

    # Upgrade connection table with denormalized fast-detail columns
    conn = sqlite3.connect(db_path)
    conn.execute("ALTER TABLE connection ADD COLUMN source_type TEXT")
    conn.execute("ALTER TABLE connection ADD COLUMN target_type TEXT")
    conn.execute("ALTER TABLE connection ADD COLUMN effective_at TEXT")
    conn.commit()
    conn.close()

    raw = _sample_raw_entities()
    t1 = datetime(2026, 6, 1, 12, 0, tzinfo=UTC)
    ds1 = transform_wikidata_snapshot(raw, fetched_at=t1)
    store.append_batch(ds1, run_id="denorm-1")

    await load_parquet_to_database(
        store, f"sqlite:///{db_path}", batch_size=2, incremental=False
    )

    conn = sqlite3.connect(db_path)
    rows = conn.execute(
        "SELECT source_type, target_type, effective_at FROM connection"
    ).fetchall()
    conn.close()
    assert len(rows) == 5
    assert all(r[0] is not None and r[1] is not None for r in rows)
    assert any(r[2] is not None for r in rows)
