"""Tests for Hive-partitioned ParquetStore, append-only writes, LazyFrame scans, and compaction."""

from datetime import UTC, datetime
from pathlib import Path

from caatch_ingestion.sources.base import WikipediaSummary
from caatch_ingestion.storage import ParquetStore
from caatch_ingestion.transform import transform_wikidata_snapshot
from tests.test_transform import _sample_raw_entities


def test_partitioned_append_lazy_scan_tombstones_and_compaction(tmp_path: Path) -> None:
    store = ParquetStore(tmp_path)
    raw = _sample_raw_entities()
    t1 = datetime(2026, 6, 1, 12, 0, tzinfo=UTC)
    t2 = datetime(2026, 6, 1, 13, 0, tzinfo=UTC)
    wiki = {
        "Yalta Conference": WikipediaSummary(
            title="Yalta Conference",
            extract="Summit held in Crimea.",
            url="https://en.wikipedia.org/wiki/Yalta_Conference",
            permalink_url="https://en.wikipedia.org/w/index.php?oldid=12345",
            revision_id="12345",
            fetched_at=t1,
        )
    }

    run_dir = store.save_raw_snapshot(
        "wikidata", raw, wiki, metadata={"mode": "ingest"}, run_id="run-001"
    )
    loaded_raw, loaded_wiki, meta = store.load_raw_snapshot(run_dir)
    assert set(loaded_raw.keys()) == set(raw.keys())
    assert meta["mode"] == "ingest"

    ds1 = transform_wikidata_snapshot(
        loaded_raw, wikipedia_summaries=loaded_wiki, fetched_at=t1
    )
    store.append_batch(ds1, run_id="run-001")

    # Verify Hive partition directories exist
    assert (
        store.entities_dir / "entity_type=event" / "ingest_date=2026-06-01"
    ).exists()
    assert (store.connections_dir / "ingest_date=2026-06-01").exists()

    # Append a second batch (simulating same-day refresh / delta) -> adds new part files
    ds2 = transform_wikidata_snapshot(
        loaded_raw, wikipedia_summaries=loaded_wiki, fetched_at=t2
    )
    merged_again = store.append_batch(ds2, run_id="run-002")
    assert merged_again.entity_counts() == ds1.entity_counts()
    assert merged_again.connections.height == ds1.connections.height
    assert merged_again.sources.height == ds1.sources.height
    files_before_compact = sum(store.partition_file_counts().values())
    assert files_before_compact == 12  # 4 entity types + conns + sources, x2 parts

    # Tombstoning a missing entity lazily hides it and its dangling connections
    missing_batch = transform_wikidata_snapshot(
        {"Q128499": {"id": "Q128499", "missing": ""}},
        seed_types={"Q128499": "place"},
        fetched_at=t2,
    )
    pruned = store.append_batch(missing_batch, run_id="run-003")
    assert pruned.entities_of_type("place").height == 1
    assert "Q128499" not in pruned.entities_of_type("place")["external_id"].to_list()
    assert pruned.connections.height == ds1.connections.height - 1

    # Compaction collapses duplicate part files down to 1 file per partition
    stats = store.compact()
    assert stats.files_before == files_before_compact
    assert stats.files_after == 6  # 4 entity types + conns + sources, 1 file each
    assert stats.entity_rows == 4
    assert stats.connection_rows == ds1.connections.height - 1
