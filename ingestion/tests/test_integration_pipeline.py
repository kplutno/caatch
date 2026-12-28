"""End-to-end integration tests for the Caatch ingestion pipeline.

Covers:
1. GDELT export + GKG separation of Event date (`occurred_at` from SQLDATE) vs
   Article publication date (`published_at` from DATEADDED).
2. Atom/RSS Publication Engine separating `<published>` (`published_at`) from
   `<updated>` (`source_updated_at`).
3. Wikipedia bio enrichment replacing missing GDELT bios & attaching provenance.
4. Parquet Enum schema evolution from legacy 4-value Enums + compaction.
5. Bulk SQLite load + second post-ingestion update verifying `fetched_at` preservation
   and automatic `source_updated_at` tracking.
"""

import sqlite3
import uuid
from datetime import UTC, datetime
from pathlib import Path

import httpx
import polars as pl
import pytest

from caatch_ingestion.config import FetchConfig, GdeltSourceConfig
from caatch_ingestion.ids import entity_uuid
from caatch_ingestion.loader import load_parquet_to_database
from caatch_ingestion.publications import fetch_rss_publications
from caatch_ingestion.sources.base import WikipediaSummary
from caatch_ingestion.sources.gdelt import (
    enrich_gdelt_dataset_bios,
    normalize_entity_name,
    transform_gdelt_rows,
)
from caatch_ingestion.storage import ParquetStore
from tests.test_loader import _init_sqlite_schema


@pytest.mark.asyncio
async def test_full_ingestion_integration_separate_dates_enum_evolution_and_updates(
    tmp_path: Path,
) -> None:
    store = ParquetStore(tmp_path / "data")
    db_path = tmp_path / "caatch.sqlite"
    _init_sqlite_schema(db_path)
    db_url = f"sqlite:///{db_path}"

    t_ingest_1 = datetime(2026, 12, 28, 19, 0, tzinfo=UTC)

    # 1. Simulate a legacy Parquet partition with the old 3-label / 4-entity Enum schema
    legacy_conn_dir = store.connections_dir / "ingest_date=2026-12-27"
    legacy_conn_dir.mkdir(parents=True, exist_ok=True)
    legacy_enum = pl.Enum(["MEMBER_OF", "LOCATED_IN", "ATTENDED"])
    pl.DataFrame(
        {
            "id": [str(uuid.uuid4())],
            "source_id": [str(uuid.uuid4())],
            "target_id": [str(uuid.uuid4())],
            "label": ["ATTENDED"],
            "description": ["legacy"],
            "start_time": [None],
            "end_time": [None],
            "updated_at": [datetime(2026, 12, 27, 10, 0, tzinfo=UTC)],
            "ingest_date": [datetime(2026, 12, 27).date()],
        },
        schema={
            "id": pl.Utf8(),
            "source_id": pl.Utf8(),
            "target_id": pl.Utf8(),
            "label": legacy_enum,
            "description": pl.Utf8(),
            "start_time": pl.Datetime("us"),
            "end_time": pl.Datetime("us"),
            "updated_at": pl.Datetime("us", time_zone="UTC"),
            "ingest_date": pl.Date(),
        },
    ).write_parquet(legacy_conn_dir / "part-legacy.parquet")

    # 2. GDELT row where event occurred on 2026-12-25 (SQLDATE) but article was written on 2026-12-28 (DATEADDED)
    gdelt_row: dict[str, object] = {
        "event_id": "555123",
        "sqldate": "20261225",
        "dateadded": "20261228181500",
        "actor1_name": "POLAND",
        "actor2_name": "NATO",
        "event_root_code": "04",
        "num_mentions": 20,
        "geo_lat": 52.2297,
        "geo_lon": 21.0122,
        "source_url": "https://www.reuters.com/world/europe/warsaw-talks/?utm_source=x",
        "slice_ts": "20261228181500",
        "parsed_country_code": "PL",
        "parsed_country_name": "Poland",
        "parsed_region": "Mazowieckie",
        "parsed_city": "Warsaw",
    }
    gkg_map = {
        "https://www.reuters.com/world/europe/warsaw-talks/?utm_source=x": {
            "v2_locations": "2#Warsaw, Poland#PL#PL#52.23#21.01#1",
            "v2_persons": "Mark Rutte,15;Warsaw,40",
            "v2_orgs": "NATO,60",
            "extras": "<PAGE_TITLE>Allies conclude Warsaw defense talks</PAGE_TITLE>",
        }
    }

    ds_gdelt = transform_gdelt_rows(
        [gdelt_row],
        gkg_by_url=gkg_map,
        gdelt_cfg=GdeltSourceConfig(enabled=True),
        fetched_at=t_ingest_1,
    )

    class _MockWiki:
        async def fetch_summaries(
            self, titles: list[str]
        ) -> dict[str, WikipediaSummary]:
            return {
                "Mark Rutte": WikipediaSummary(
                    title="Mark Rutte",
                    extract="Mark Rutte is a Dutch politician serving as Secretary General of NATO.",
                    url="https://en.wikipedia.org/wiki/Mark_Rutte",
                    permalink_url="https://en.wikipedia.org/w/index.php?oldid=555",
                    revision_id="555",
                    fetched_at=t_ingest_1,
                )
            }

    ds_gdelt = await enrich_gdelt_dataset_bios(
        ds_gdelt,
        FetchConfig(enrich_wikipedia=True),
        wikipedia_client=_MockWiki(),  # type: ignore[arg-type]
        fetched_at=t_ingest_1,
    )
    store.append_batch(ds_gdelt, run_id="gdelt-1")

    # 3. Atom feed with distinct <published> and later <updated> timestamps mentioning Mark Rutte
    atom_xml = """<?xml version="1.0" encoding="utf-8"?>
    <feed xmlns="http://www.w3.org/2005/Atom">
      <title>Politico Europe</title>
      <entry>
        <title>Mark Rutte outlines NATO spending plan</title>
        <link href="https://www.politico.eu/article/rutte-nato-plan/?fbclid=123" rel="alternate"/>
        <published>2026-12-27T09:00:00Z</published>
        <updated>2026-12-28T16:30:00Z</updated>
        <summary>NATO leadership reviews European defense posture.</summary>
      </entry>
    </feed>"""

    rutte_id = entity_uuid("gdelt_person", normalize_entity_name("Mark Rutte"))

    def _rss_handler(request: httpx.Request) -> httpx.Response:
        return httpx.Response(200, text=atom_xml)

    async with httpx.AsyncClient(
        transport=httpx.MockTransport(_rss_handler)
    ) as rss_http:
        ds_rss = await fetch_rss_publications(
            ["https://www.politico.eu/feed"],
            fetch_config=FetchConfig(),
            known_by_name={("person", "mark rutte"): rutte_id},
            http_client=rss_http,
            fetched_at=t_ingest_1,
        )

    store.append_batch(ds_rss, run_id="rss-1")

    # 4. Compact across legacy + new Enum Parquet files (verifies seamless Enum schema evolution)
    c_stats = store.compact()
    assert c_stats.entity_rows >= 5
    assert c_stats.connection_rows >= 4

    # 5. Bulk load into SQLite & verify separate event date vs article published_at / source_updated_at
    load1 = await load_parquet_to_database(store, db_url)
    assert load1.entities_loaded >= 5

    conn = sqlite3.connect(db_path)
    ev_occurred, ev_published = conn.execute(
        "SELECT occurred_at, published_at FROM entity WHERE type = 'event'"
    ).fetchone()
    reuters_occ, reuters_pub, reuters_upd = conn.execute(
        "SELECT occurred_at, published_at, source_updated_at FROM entity WHERE type = 'publication' AND publisher = 'Reuters'"
    ).fetchone()
    politico_pub, politico_upd = conn.execute(
        "SELECT published_at, source_updated_at FROM entity WHERE type = 'publication' AND publisher = 'Politico Europe'"
    ).fetchone()
    rutte_desc = conn.execute(
        "SELECT description FROM entity WHERE type = 'person' AND name = 'Mark Rutte'"
    ).fetchone()[0]
    conn.close()

    # Event happened Dec 25; Reuters article was written Dec 28 (completely separate!)
    assert ev_occurred.startswith("2026-12-25")
    assert ev_published is None
    assert reuters_occ is None
    assert reuters_pub.startswith("2026-12-28 18:15:00")
    assert reuters_upd is None

    # Atom article carries both published_at (Dec 27) and upstream updated_at (Dec 28 16:30)
    assert politico_pub.startswith("2026-12-27 09:00:00")
    assert politico_upd.startswith("2026-12-28 16:30:00")
    assert "Secretary General of NATO" in rutte_desc

    # 6. Simulate a later re-ingestion of the Reuters article (post-ingestion update)
    t_ingest_2 = datetime(2026, 12, 28, 22, 0, tzinfo=UTC)
    ds_reingest = transform_gdelt_rows(
        [gdelt_row],
        gkg_by_url=gkg_map,
        gdelt_cfg=GdeltSourceConfig(enabled=True),
        fetched_at=t_ingest_2,
    )
    store.append_batch(ds_reingest, run_id="gdelt-2")
    load2 = await load_parquet_to_database(store, db_url, incremental=True)
    assert load2.sources_loaded > 0

    conn = sqlite3.connect(db_path)
    src_pub, src_fetched, src_updated = conn.execute(
        "SELECT published_at, fetched_at, source_updated_at FROM source_reference "
        "WHERE target_type = 'publication' AND source_name = 'gdelt_news'"
    ).fetchone()
    conn.close()

    # Original article creation date & original ingestion timestamp preserved; update timestamp recorded!
    assert src_pub.startswith("2026-12-28 18:15:00")
    assert src_fetched.startswith("2026-12-28 19:00:00")
    assert src_updated.startswith("2026-12-28 22:00:00")
