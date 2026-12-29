"""End-to-end offline tests for run_ingest, run_transform, and incremental run_refresh."""

from pathlib import Path
from typing import Any

import httpx
import pytest

from caatch_pipelines.config import FetchConfig, SeedConfig
from caatch_pipelines.pipeline import run_ingest, run_refresh, run_transform
from caatch_pipelines.sources.wikidata import WikidataClient
from caatch_pipelines.sources.wikipedia import WikipediaClient
from caatch_pipelines.storage import ParquetStore
from tests.test_transform import _sample_raw_entities


def _make_mock_transport(
    entities_db: dict[str, dict[str, Any]],
    wiki_extracts: dict[str, tuple[str, str]],
) -> httpx.MockTransport:
    def handler(request: httpx.Request) -> httpx.Response:
        if "wikidata.org/w/api.php" in str(request.url):
            ids = request.url.params.get("ids", "").split("|")
            props = request.url.params.get("props", "")
            resp_entities: dict[str, Any] = {}
            for qid in ids:
                if qid in entities_db:
                    ent = entities_db[qid]
                    if props == "info":
                        resp_entities[qid] = {
                            "id": ent["id"],
                            "lastrevid": ent["lastrevid"],
                            "modified": ent["modified"],
                        }
                    else:
                        resp_entities[qid] = ent
                else:
                    resp_entities[qid] = {"id": qid, "missing": ""}
            return httpx.Response(200, json={"entities": resp_entities})

        if "wikipedia.org/w/api.php" in str(request.url):
            titles = request.url.params.get("titles", "").split("|")
            pages: list[dict[str, Any]] = []
            for title in titles:
                if title in wiki_extracts:
                    extract, rev = wiki_extracts[title]
                    slug = title.replace(" ", "_")
                    pages.append(
                        {
                            "title": title,
                            "extract": extract,
                            "fullurl": f"https://en.wikipedia.org/wiki/{slug}",
                            "revisions": [{"revid": int(rev)}],
                        }
                    )
                else:
                    pages.append({"title": title, "missing": True})
            return httpx.Response(200, json={"query": {"pages": pages}})

        return httpx.Response(404)

    return httpx.MockTransport(handler)


@pytest.mark.asyncio
async def test_ingest_transform_and_incremental_refresh(tmp_path: Path) -> None:
    entities_db = _sample_raw_entities()
    wiki_extracts = {
        "Yalta Conference": ("Initial Yalta summary.", "111"),
        "Winston Churchill": ("Initial Churchill summary.", "222"),
    }

    fetch_cfg = FetchConfig(request_delay_seconds=0.0, enrich_wikipedia=True)
    seed_cfg = SeedConfig(
        name="test-seed",
        seed_events=["Q161227"],
        fetch=fetch_cfg,
    )
    store = ParquetStore(tmp_path)

    transport = _make_mock_transport(entities_db, wiki_extracts)
    async with httpx.AsyncClient(transport=transport) as http_client:
        wd = WikidataClient(fetch_cfg, http_client=http_client)
        wp = WikipediaClient(fetch_cfg, http_client=http_client)

        ingest_res = await run_ingest(
            seed_cfg, store, wikidata_client=wd, wikipedia_client=wp, run_id="init"
        )
        assert ingest_res.dataset.entity_counts() == {
            "person": 1,
            "event": 1,
            "place": 2,
            "organization": 1,
            "publication": 0,
        }
        assert ingest_res.dataset.connections.height == 5
        assert ingest_res.wikipedia_summary_count == 2

        retransformed = run_transform(store, overwrite=True)
        assert retransformed.entity_counts() == ingest_res.dataset.entity_counts()

        noop_refresh = await run_refresh(
            fetch_cfg, store, wikidata_client=wd, wikipedia_client=wp
        )
        assert noop_refresh.checked_count == 5
        assert noop_refresh.changed_count == 0
        assert noop_refresh.raw_snapshot_dir is None

        # Bump revision & summary on Winston Churchill (Q8016) only
        entities_db["Q8016"]["lastrevid"] = 2099
        entities_db["Q8016"]["modified"] = "2026-12-01T00:00:00Z"
        wiki_extracts["Winston Churchill"] = ("Updated Churchill summary.", "223")

        refresh_res = await run_refresh(
            fetch_cfg, store, wikidata_client=wd, wikipedia_client=wp, run_id="ref1"
        )
        assert refresh_res.checked_count == 5
        assert refresh_res.changed_count == 1
        assert refresh_res.raw_snapshot_dir is not None

        person = refresh_res.dataset.entities_of_type("person").to_dicts()[0]
        assert person["description"] == "Updated Churchill summary."
        assert refresh_res.dataset.connections.height == 5
        urls = set(refresh_res.dataset.sources["url"].to_list())
        assert "https://en.wikipedia.org/w/index.php?oldid=223" in urls

        # 5. Re-running incremental ingest skips already-cataloged seeds (0 fetches!)
        second_ingest = await run_ingest(
            seed_cfg, store, wikidata_client=wd, wikipedia_client=wp, incremental=True
        )
        assert second_ingest.fetched_entity_count == 0
        assert second_ingest.skipped_cached_count == 1
        assert second_ingest.raw_snapshot_dir is None

        # 6. TTL-aware refresh skips recently fetched entities without calling API
        ttl_refresh = await run_refresh(
            fetch_cfg,
            store,
            stale_after_days=30.0,
            wikidata_client=wd,
            wikipedia_client=wp,
        )
        assert ttl_refresh.checked_count == 0
        assert ttl_refresh.skipped_fresh_count == 5
        assert ttl_refresh.changed_count == 0
