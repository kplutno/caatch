"""Tests for versioned disk snapshots (Parquet & JSONL.gz), reproducible DB restore, and dual-target pipelines."""

import json
import sqlite3
import uuid
from datetime import UTC, datetime, timedelta
from pathlib import Path

import pytest

from caatch_pipelines.cli import main as cli_main
from caatch_pipelines.disk_pipelines import (
    resolve_storage_target,
    run_compute_similarities_on_disk,
    run_deduplicate_on_disk,
    run_enrich_descriptions_on_disk,
    run_precompute_on_disk,
    run_promote_publications_on_disk,
    run_quality_check_on_disk,
    run_refresh_weights_on_disk,
)
from caatch_pipelines.snapshot import (
    diff_snapshots,
    export_db_snapshot,
    list_snapshots,
    prune_snapshots,
    read_snapshot_tables,
    restore_db_snapshot,
    verify_snapshot,
)


def _init_sqlite_schema(db_path: Path) -> None:
    """Create the complete Caatch SQLite schema mirroring production CockroachDB tables."""
    conn = sqlite3.connect(db_path)
    cur = conn.cursor()
    cur.executescript(
        """
        CREATE TABLE alembic_version (version_num TEXT PRIMARY KEY);
        INSERT INTO alembic_version (version_num) VALUES ('r5c0d289g4b7');

        CREATE TABLE entity (
            id TEXT PRIMARY KEY,
            type TEXT NOT NULL,
            external_id TEXT,
            name TEXT NOT NULL,
            description TEXT,
            occurred_at TEXT,
            ended_at TEXT,
            ingested_at TEXT,
            origin TEXT NOT NULL DEFAULT 'ingested',
            connection_count INTEGER NOT NULL DEFAULT 0,
            relevance_score REAL NOT NULL DEFAULT 0.0,
            country_code TEXT,
            country_name TEXT,
            region TEXT,
            city TEXT,
            latitude REAL,
            longitude REAL,
            place_kind TEXT,
            url TEXT,
            publisher TEXT,
            published_at TEXT,
            source_updated_at TEXT,
            media_leaning TEXT,
            media_reliability REAL,
            is_fictional INTEGER NOT NULL DEFAULT 0,
            is_journalist INTEGER NOT NULL DEFAULT 0,
            is_parent_event INTEGER NOT NULL DEFAULT 0,
            parent_event_id TEXT,
            event_size TEXT,
            event_scope TEXT,
            subevent_count INTEGER NOT NULL DEFAULT 0
        );

        CREATE TABLE media_outlet (
            domain TEXT PRIMARY KEY,
            name TEXT NOT NULL,
            aliases_csv TEXT,
            country_code TEXT,
            political_leaning TEXT NOT NULL,
            leaning_score REAL NOT NULL,
            reliability_tier TEXT NOT NULL,
            reliability_score REAL NOT NULL,
            is_state_media INTEGER NOT NULL DEFAULT 0,
            human_verified INTEGER NOT NULL DEFAULT 0,
            notes TEXT,
            updated_at TEXT NOT NULL
        );

        CREATE TABLE entity_alias (
            alias_id TEXT PRIMARY KEY,
            canonical_id TEXT NOT NULL,
            entity_type TEXT NOT NULL,
            reason TEXT NOT NULL,
            merged_at TEXT NOT NULL
        );

        CREATE TABLE connection (
            id TEXT PRIMARY KEY,
            source_id TEXT NOT NULL,
            target_id TEXT NOT NULL,
            source_type TEXT,
            target_type TEXT,
            effective_at TEXT,
            label TEXT NOT NULL,
            description TEXT,
            start_time TEXT,
            end_time TEXT,
            origin TEXT NOT NULL DEFAULT 'ingested',
            freshness REAL NOT NULL DEFAULT 0.0,
            weight REAL NOT NULL DEFAULT 0.0,
            smart_rank_score REAL NOT NULL DEFAULT 0.0,
            weight_updated_at TEXT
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

        CREATE TABLE entity_vector (
            entity_id TEXT PRIMARY KEY,
            vector_dim INTEGER NOT NULL,
            vector_json TEXT NOT NULL,
            norm REAL NOT NULL,
            feature_count INTEGER NOT NULL,
            vector_version TEXT NOT NULL,
            updated_at TEXT NOT NULL
        );

        CREATE TABLE entity_similarity (
            source_id TEXT NOT NULL,
            target_id TEXT NOT NULL,
            score REAL NOT NULL,
            graph_score REAL NOT NULL,
            text_score REAL NOT NULL,
            geo_score REAL NOT NULL,
            shared_events INTEGER NOT NULL,
            shared_orgs INTEGER NOT NULL,
            shared_places INTEGER NOT NULL,
            reasons_json TEXT,
            updated_at TEXT NOT NULL,
            PRIMARY KEY (source_id, target_id)
        );

        CREATE TABLE event_mention_projection (
            event_id TEXT NOT NULL,
            group_rank INTEGER NOT NULL,
            canonical_connection_id TEXT NOT NULL,
            canonical_publication_id TEXT NOT NULL,
            article_copies_count INTEGER NOT NULL,
            payload_json TEXT NOT NULL,
            updated_at TEXT NOT NULL,
            PRIMARY KEY (event_id, group_rank)
        );

        CREATE TABLE person_feed_projection (
            person_id TEXT PRIMARY KEY,
            top_events_json TEXT NOT NULL,
            connection_breakdown_json TEXT NOT NULL,
            event_count INTEGER NOT NULL,
            updated_at TEXT NOT NULL
        );

        CREATE TABLE editorial_feedback (
            id TEXT PRIMARY KEY,
            category TEXT NOT NULL,
            target_name TEXT,
            target_entity_id TEXT,
            message TEXT NOT NULL,
            status TEXT NOT NULL,
            author_id INTEGER,
            author_email TEXT NOT NULL,
            author_role TEXT NOT NULL,
            created_at TEXT NOT NULL,
            resolved_at TEXT,
            resolved_by_email TEXT
        );

        CREATE TABLE pipeline_run (
            id TEXT PRIMARY KEY,
            pipeline_name TEXT NOT NULL,
            status TEXT NOT NULL,
            started_at TEXT NOT NULL,
            finished_at TEXT,
            duration_ms REAL,
            summary_json TEXT,
            error_message TEXT
        );

        CREATE TABLE dirty_work_queue (
            id TEXT PRIMARY KEY,
            entity_id TEXT,
            entity_type TEXT,
            reason TEXT NOT NULL,
            created_at TEXT NOT NULL,
            processed_at TEXT
        );

        CREATE TABLE user (
            id INTEGER PRIMARY KEY,
            name TEXT NOT NULL,
            email TEXT NOT NULL,
            password_hash TEXT NOT NULL,
            role TEXT NOT NULL,
            is_active INTEGER NOT NULL,
            token_version INTEGER NOT NULL,
            failed_login_attempts INTEGER NOT NULL,
            locked_until TEXT,
            created_at TEXT NOT NULL,
            last_login_at TEXT
        );
        """
    )
    conn.commit()
    conn.close()


def _seed_sample_db(db_path: Path) -> dict[str, str]:
    now = datetime.now(UTC).replace(tzinfo=None)
    now_s = now.isoformat(sep=" ")
    recent_s = (now - timedelta(hours=4)).isoformat(sep=" ")

    p1 = uuid.uuid4()
    p2 = uuid.uuid4()
    p2_dup = uuid.uuid4()
    parent_ev = uuid.uuid4()
    ev1 = uuid.uuid4()
    ev2 = uuid.uuid4()
    ev3 = uuid.uuid4()
    pub1 = uuid.uuid4()
    conn1 = uuid.uuid4()
    conn2 = uuid.uuid4()
    conn3 = uuid.uuid4()
    conn4 = uuid.uuid4()
    src1 = uuid.uuid4()
    src2 = uuid.uuid4()
    fb1 = uuid.uuid4()

    conn = sqlite3.connect(db_path)
    cur = conn.cursor()
    cur.executemany(
        """
        INSERT INTO entity (
            id, type, external_id, name, description, occurred_at, ingested_at, origin,
            connection_count, relevance_score, country_code, country_name, url, publisher,
            published_at, media_leaning, media_reliability, is_fictional, is_journalist,
            is_parent_event, parent_event_id, event_size, event_scope, subevent_count
        ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
        """,
        [
            (
                p1.hex,
                "person",
                "Q1",
                "Donald Tusk",
                "Prime Minister of Poland",
                None,
                now_s,
                "ingested",
                3,
                12.5,
                "PL",
                "Poland",
                None,
                None,
                None,
                None,
                None,
                0,
                0,
                0,
                None,
                None,
                None,
                0,
            ),
            (
                p2.hex,
                "person",
                "Q2",
                "Radosław Sikorski",
                "Polish Foreign Minister",
                None,
                now_s,
                "ingested",
                2,
                8.0,
                "PL",
                "Poland",
                None,
                None,
                None,
                None,
                None,
                0,
                0,
                0,
                None,
                None,
                None,
                0,
            ),
            (
                p2_dup.hex,
                "person",
                None,
                "Radoslaw Sikorski",
                "Public figure mentioned in news.",
                None,
                now_s,
                "ingested",
                0,
                0.0,
                "PL",
                "Poland",
                None,
                None,
                None,
                None,
                None,
                0,
                0,
                0,
                None,
                None,
                None,
                0,
            ),
            (
                parent_ev.hex,
                "event",
                None,
                "Poland–EU Security Summit",
                "International storyline covering 1 development.",
                recent_s,
                now_s,
                "storyline",
                2,
                15.0,
                "PL",
                "Poland",
                None,
                None,
                None,
                None,
                None,
                0,
                0,
                1,
                None,
                "medium",
                "international",
                1,
            ),
            (
                ev1.hex,
                "event",
                "e1",
                "Tusk hosts European security summit in Warsaw",
                "Leaders discussed NATO readiness.",
                recent_s,
                now_s,
                "ingested",
                2,
                6.0,
                "PL",
                "Poland",
                None,
                None,
                None,
                None,
                None,
                0,
                0,
                0,
                parent_ev.hex,
                "minor",
                "international",
                0,
            ),
            (
                ev2.hex,
                "event",
                "e2",
                "Russia violates Finland airspace with military drone",
                "Helsinki summons Russian envoy.",
                recent_s,
                now_s,
                "ingested",
                1,
                5.0,
                "FI",
                "Finland",
                None,
                None,
                None,
                None,
                None,
                0,
                0,
                0,
                None,
                None,
                None,
                0,
            ),
            (
                ev3.hex,
                "event",
                "e3",
                "Finland investigates Russian airspace violation incident",
                "Border guard reports airspace breach.",
                recent_s,
                now_s,
                "ingested",
                1,
                5.0,
                "FI",
                "Finland",
                None,
                None,
                None,
                None,
                None,
                0,
                0,
                0,
                None,
                None,
                None,
                0,
            ),
            (
                pub1.hex,
                "publication",
                "u1",
                "European leaders meet in Warsaw",
                None,
                None,
                now_s,
                "ingested",
                1,
                2.0,
                "PL",
                "Poland",
                "https://reuters.com/world/warsaw-summit",
                "reuters.com",
                recent_s,
                "center",
                0.92,
                0,
                0,
                0,
                None,
                None,
                None,
                0,
            ),
        ],
    )
    cur.execute(
        """
        INSERT INTO media_outlet VALUES (
            'reuters.com', 'Reuters', 'reuters', 'GB', 'center', 0.0, 'high', 0.92, 0, 1, 'Wire service', ?
        )
        """,
        (now_s,),
    )
    cur.executemany(
        """
        INSERT INTO connection (
            id, source_id, target_id, source_type, target_type, effective_at,
            label, description, origin, freshness, weight, smart_rank_score, weight_updated_at
        ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
        """,
        [
            (
                conn1.hex,
                p1.hex,
                ev1.hex,
                "person",
                "event",
                recent_s,
                "ATTENDED",
                "Hosted summit",
                "ingested",
                0.95,
                4.2,
                4.1,
                now_s,
            ),
            (
                conn2.hex,
                p2.hex,
                ev1.hex,
                "person",
                "event",
                recent_s,
                "ATTENDED",
                "Attended summit",
                "ingested",
                0.95,
                3.8,
                3.7,
                now_s,
            ),
            (
                conn3.hex,
                pub1.hex,
                ev1.hex,
                "publication",
                "event",
                recent_s,
                "MENTIONS",
                None,
                "ingested",
                0.95,
                2.5,
                2.4,
                now_s,
            ),
            (
                conn4.hex,
                p1.hex,
                ev2.hex,
                "person",
                "event",
                recent_s,
                "ATTENDED",
                "Commented on breach",
                "ingested",
                0.90,
                2.1,
                2.0,
                now_s,
            ),
        ],
    )
    cur.executemany(
        """
        INSERT INTO source_reference VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
        """,
        [
            (
                src1.hex,
                "event",
                ev1.hex,
                "reuters",
                "r1",
                "https://reuters.com/world/warsaw-summit",
                "European leaders meet in Warsaw",
                None,
                recent_s,
                None,
                now_s,
            ),
            (
                src2.hex,
                "event",
                ev2.hex,
                "bbc",
                "b1",
                "https://bbc.com/news/finland-airspace",
                "Finland reports Russian airspace breach",
                None,
                recent_s,
                None,
                now_s,
            ),
        ],
    )
    cur.execute(
        """
        INSERT INTO entity_vector VALUES (?, 4, ?, 1.0, 1, 'hybrid_v1', ?)
        """,
        (p1.hex, json.dumps([0.5, 0.5, 0.5, 0.5]), now_s),
    )
    cur.execute(
        """
        INSERT INTO editorial_feedback VALUES (?, 'data_quality', 'Donald Tusk', ?, 'Check bio', 'open', 1, 'mod@example.com', 'moderator', ?, NULL, NULL)
        """,
        (fb1.hex, p1.hex, now_s),
    )
    # Sensitive user row must NOT be exported by default
    cur.execute(
        """
        INSERT INTO user VALUES (1, 'Admin', 'admin@example.com', 'SECRET_HASH', 'admin', 1, 0, 0, NULL, ?, NULL)
        """,
        (now_s,),
    )
    conn.commit()
    conn.close()
    return {
        "p1": str(p1),
        "p2": str(p2),
        "p2_dup": str(p2_dup),
        "parent_ev": str(parent_ev),
        "ev1": str(ev1),
    }


@pytest.mark.asyncio
@pytest.mark.parametrize("disk_fmt", ["parquet", "jsonl"])
async def test_snapshot_export_verify_and_full_db_restore_roundtrip(
    tmp_path: Path, disk_fmt: str
) -> None:
    src_db = tmp_path / "source.db"
    dst_db = tmp_path / "reproduced.db"
    snaps_dir = tmp_path / "snapshots"
    _init_sqlite_schema(src_db)
    _init_sqlite_schema(dst_db)
    ids = _seed_sample_db(src_db)

    manifest = await export_db_snapshot(
        f"sqlite:///{src_db}",
        snaps_dir,
        version=f"v1_{disk_fmt}",
        fmt=disk_fmt,  # type: ignore[arg-type]
        source_pipeline="test_export",
    )
    assert manifest.version == f"v1_{disk_fmt}"
    assert manifest.format == disk_fmt
    assert manifest.alembic_revision == "r5c0d289g4b7"
    assert manifest.tables["entity"].row_count == 8
    assert manifest.tables["connection"].row_count == 4
    assert manifest.tables["media_outlet"].row_count == 1
    assert manifest.tables["editorial_feedback"].row_count == 1
    # User password hashes excluded by default for security
    assert "user" not in manifest.tables

    # Checksum verification succeeds
    ver = verify_snapshot(snaps_dir, version="latest")
    assert ver.valid is True
    assert ver.errors == []
    assert len(list_snapshots(snaps_dir)) == 1

    # Reproduce brand-new empty DB from disk snapshot
    rstats = await restore_db_snapshot(
        f"sqlite:///{dst_db}",
        snaps_dir,
        version="latest",
        clear=True,
    )
    assert rstats.tables_restored["entity"] == 8
    assert rstats.tables_restored["connection"] == 4
    assert rstats.tables_restored["media_outlet"] == 1
    assert rstats.tables_restored["entity_vector"] == 1
    assert rstats.tables_restored["editorial_feedback"] == 1

    # Verify Storyline parent_event_id relationship & weighted edges reproduced identically
    conn = sqlite3.connect(dst_db)
    row = conn.execute(
        "SELECT parent_event_id, event_size, event_scope FROM entity WHERE id = ?",
        (uuid.UUID(ids["ev1"]).hex,),
    ).fetchone()
    assert row is not None
    assert row[0] == uuid.UUID(ids["parent_ev"]).hex
    assert row[1] == "minor"
    assert row[2] == "international"

    user_cnt = conn.execute("SELECT count(*) FROM user").fetchone()[0]
    assert user_cnt == 0
    conn.close()

    # Tampering with an artifact must fail SHA-256 verification
    artifact_file = (
        snaps_dir / manifest.version / manifest.tables["media_outlet"].filename
    )
    artifact_file.write_bytes(artifact_file.read_bytes() + b"CORRUPT")
    tampered = verify_snapshot(snaps_dir, version=manifest.version)
    assert tampered.valid is False
    assert any("SHA-256 mismatch" in e for e in tampered.errors)


@pytest.mark.asyncio
async def test_all_pipelines_run_offline_on_disk_and_version_lineage(
    tmp_path: Path,
) -> None:
    src_db = tmp_path / "source.db"
    snaps_dir = tmp_path / "snapshots"
    _init_sqlite_schema(src_db)
    _seed_sample_db(src_db)

    assert resolve_storage_target("cockroach", "parquet") == ("cockroach", "parquet")
    assert resolve_storage_target("parquet", "jsonl") == ("disk", "parquet")
    assert resolve_storage_target("jsonl", "parquet") == ("disk", "jsonl")
    assert resolve_storage_target("both", "jsonl") == ("both", "jsonl")

    # Seed v0 snapshot on disk
    m0 = await export_db_snapshot(
        f"sqlite:///{src_db}", snaps_dir, version="v0", fmt="parquet"
    )

    # 1. Deduplicate offline -> creates v1_dedup with entity_alias tombstone
    dstats, m1 = run_deduplicate_on_disk(
        snaps_dir, input_version=m0.version, output_version="v1_dedup", fmt="parquet"
    )
    assert m1 is not None
    assert m1.parent_version == "v0"
    assert dstats["entities_merged"] == 1
    assert m1.tables["entity"].row_count == 7
    assert m1.tables["entity_alias"].row_count == 1

    # 2. Promote publications offline -> creates v2_pubs (bbc.com article promoted)
    pstats, m2 = run_promote_publications_on_disk(
        snaps_dir, input_version="v1_dedup", output_version="v2_pubs", fmt="parquet"
    )
    assert pstats["publications_created"] == 1
    assert pstats["mentions_created"] == 1
    assert m2.parent_version == "v1_dedup"

    # 3. Refresh weights offline -> creates v3_weights (JSONL format test!)
    wstats, m3 = run_refresh_weights_on_disk(
        snaps_dir, input_version="v2_pubs", output_version="v3_weights", fmt="jsonl"
    )
    assert m3.format == "jsonl"
    assert wstats["links_updated"] >= 4
    _, frames3 = read_snapshot_tables(snaps_dir, version="v3_weights")
    assert (
        frames3["entity"].filter(frames3["entity"]["name"] == "Donald Tusk")[
            "connection_count"
        ][0]
        >= 2
    )

    # 4. Compute similarities offline -> creates v4_sim (Tusk <-> Sikorski share ev1!)
    sstats, m4 = run_compute_similarities_on_disk(
        snaps_dir, input_version="v3_weights", output_version="v4_sim", fmt="parquet"
    )
    assert sstats["similarity_pairs_stored"] >= 2
    assert m4.tables["entity_similarity"].row_count >= 2

    # 5. Enrich descriptions offline -> creates v5_enrich
    estats, m5 = run_enrich_descriptions_on_disk(
        snaps_dir, input_version="v4_sim", output_version="v5_enrich", fmt="parquet"
    )
    assert estats["candidates_scanned"] >= 1
    assert m5.parent_version == "v4_sim"

    # 6. Precompute Storylines + embeddings offline -> creates v6_precompute
    pc_stats, m6 = await run_precompute_on_disk(
        snaps_dir,
        input_version="v5_enrich",
        output_version="v6_precompute",
        fmt="parquet",
        min_parent_subevents=3,
        max_people_storylines=20,
    )
    assert pc_stats["events_embedded"] >= 1
    assert m6.tables["entity_vector"].row_count >= 2

    # 7. Quality check offline against latest disk snapshot
    qreport = run_quality_check_on_disk(snaps_dir, input_version="v6_precompute")
    assert qreport["overall_status"] in ("pass", "warn")
    assert qreport["failed_checks"] == 0

    # 8. Diff & Prune snapshot versions
    diff = diff_snapshots(snaps_dir, "v0", "v6_precompute")
    assert diff["version_a"] == "v0"
    assert diff["version_b"] == "v6_precompute"
    assert diff["tables"]["entity_alias"]["row_delta"] == 1

    pruned = prune_snapshots(snaps_dir, keep_latest=3)
    assert pruned == 4
    assert len(list_snapshots(snaps_dir)) == 3


def test_cli_snapshot_and_disk_pipeline_commands(tmp_path: Path) -> None:
    data_dir = tmp_path / "data"
    src_db = tmp_path / "cli_src.db"
    dst_db = tmp_path / "cli_dst.db"
    _init_sqlite_schema(src_db)
    _init_sqlite_schema(dst_db)
    _seed_sample_db(src_db)

    # Export via CLI
    rc = cli_main(
        [
            "--data-dir",
            str(data_dir),
            "snapshot",
            "export",
            "--database-url",
            f"sqlite:///{src_db}",
            "--version",
            "v_cli_1",
            "--format",
            "parquet",
        ]
    )
    assert rc == 0

    # Run refresh-weights via CLI directly on disk Parquet (no DB needed!)
    rc = cli_main(
        [
            "--data-dir",
            str(data_dir),
            "refresh-weights",
            "--target",
            "parquet",
            "--snapshot-version",
            "v_cli_1",
            "--output-version",
            "v_cli_2",
        ]
    )
    assert rc == 0

    # Verify, list, diff, and restore into dst_db via CLI
    assert (
        cli_main(
            ["--data-dir", str(data_dir), "snapshot", "verify", "--version", "v_cli_2"]
        )
        == 0
    )
    assert cli_main(["--data-dir", str(data_dir), "snapshot", "list"]) == 0
    assert (
        cli_main(
            ["--data-dir", str(data_dir), "snapshot", "diff", "v_cli_1", "v_cli_2"]
        )
        == 0
    )
    assert (
        cli_main(
            [
                "--data-dir",
                str(data_dir),
                "snapshot",
                "restore",
                "--database-url",
                f"sqlite:///{dst_db}",
                "--version",
                "v_cli_2",
                "--clear",
            ]
        )
        == 0
    )
    assert (
        cli_main(
            [
                "--data-dir",
                str(data_dir),
                "quality-check",
                "--target",
                "disk",
                "--snapshot-version",
                "v_cli_2",
                "--fail-on-error",
            ]
        )
        == 0
    )
