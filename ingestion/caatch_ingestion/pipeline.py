"""End-to-end ingestion, offline re-transformation, and incremental refresh workflows."""

from dataclasses import dataclass
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import polars as pl

from caatch_ingestion.config import FetchConfig, SeedConfig
from caatch_ingestion.sources.base import WikipediaSummary
from caatch_ingestion.sources.wikidata import (
    EVENT_NEIGHBOR_PROPS,
    ORG_NEIGHBOR_PROPS,
    PERSON_NEIGHBOR_PROPS,
    PLACE_NEIGHBOR_PROPS,
    WikidataClient,
    extract_claim_qids,
)
from caatch_ingestion.sources.wikipedia import WikipediaClient
from caatch_ingestion.storage import ParquetStore
from caatch_ingestion.transform import (
    PERSON_P31,
    TransformedDataset,
    transform_wikidata_snapshot,
)


@dataclass
class IngestResult:
    raw_snapshot_dir: Path
    dataset: TransformedDataset
    fetched_entity_count: int
    wikipedia_summary_count: int


@dataclass
class RefreshResult:
    checked_count: int
    changed_count: int
    missing_count: int
    raw_snapshot_dir: Path | None
    dataset: TransformedDataset


def _collect_role_hints_and_neighbors(
    entities: dict[str, dict[str, Any]],
    *,
    props: tuple[str, ...],
    seen: set[str],
    role_hints: dict[str, str],
    limit: int,
) -> list[str]:
    """Discover unseen neighbor QIDs and record role-based type hints."""
    place_props = {"P276", "P17", "P131", "P159", "P27", "P19", "P551"}
    org_props = {"P463", "P102", "P664"}

    discovered: list[str] = []
    for entity in entities.values():
        if "missing" in entity:
            continue
        for prop in props:
            for qid in extract_claim_qids(entity, prop):
                if prop in place_props:
                    role_hints.setdefault(qid, "place")
                elif prop in org_props:
                    role_hints.setdefault(qid, "organization")
                if qid not in seen:
                    seen.add(qid)
                    discovered.append(qid)
                    if len(discovered) >= limit:
                        return discovered
    return discovered


def _collect_wiki_titles(
    raw_entities: dict[str, dict[str, Any]], language: str
) -> list[str]:
    site_key = f"{language}wiki"
    titles: list[str] = []
    seen: set[str] = set()
    for entity in raw_entities.values():
        if "missing" in entity:
            continue
        title = entity.get("sitelinks", {}).get(site_key, {}).get("title")
        if isinstance(title, str) and title.strip() and title not in seen:
            seen.add(title)
            titles.append(title.strip())
    return titles


async def run_ingest(
    seed_config: SeedConfig,
    store: ParquetStore,
    *,
    wikidata_client: WikidataClient | None = None,
    wikipedia_client: WikipediaClient | None = None,
    run_id: str | None = None,
) -> IngestResult:
    """Fetch seed + neighbor entities from Wikidata/Wikipedia and write Parquet tables."""
    owns_wd = wikidata_client is None
    owns_wp = wikipedia_client is None
    wd = wikidata_client or WikidataClient(seed_config.fetch)
    wp = wikipedia_client or WikipediaClient(seed_config.fetch)

    try:
        # 1. Build seed list and explicit type hints
        seed_types: dict[str, str] = {}
        discovered_events = await wd.discover_events_sparql(
            seed_config.sparql_discovery
        )
        for qid in [*seed_config.seed_events, *discovered_events]:
            seed_types[qid] = "event"
        for qid in seed_config.seed_persons:
            seed_types[qid] = "person"
        for qid in seed_config.seed_organizations:
            seed_types[qid] = "organization"
        for qid in seed_config.seed_places:
            seed_types[qid] = "place"

        seed_qids = list(seed_types.keys())
        if not seed_qids:
            raise ValueError("Seed configuration produced zero QIDs to ingest.")

        # 2. Fetch seed entities
        raw_entities = await wd.fetch_entities(seed_qids)
        seen_qids: set[str] = set(raw_entities.keys()) | {
            str(e.get("id")) for e in raw_entities.values() if e.get("id")
        }
        role_hints: dict[str, str] = {}
        remaining_budget = seed_config.fetch.max_neighbor_entities

        # 3. Hop 1: hydrate neighbors referenced by seed events / orgs / places
        if remaining_budget > 0:
            hop1_props = tuple(
                dict.fromkeys(
                    (*EVENT_NEIGHBOR_PROPS, *ORG_NEIGHBOR_PROPS, *PLACE_NEIGHBOR_PROPS)
                )
            )
            hop1_qids = _collect_role_hints_and_neighbors(
                raw_entities,
                props=hop1_props,
                seen=seen_qids,
                role_hints=role_hints,
                limit=remaining_budget,
            )
            if hop1_qids:
                hop1_entities = await wd.fetch_entities(hop1_qids)
                raw_entities.update(hop1_entities)
                remaining_budget = max(0, remaining_budget - len(hop1_qids))

        # 4. Hop 2: optionally hydrate memberships & locations of discovered people
        if seed_config.fetch.hydrate_person_memberships and remaining_budget > 0:
            person_entities = {
                qid: ent
                for qid, ent in raw_entities.items()
                if "missing" not in ent
                and (
                    seed_types.get(qid) == "person"
                    or bool(set(extract_claim_qids(ent, "P31")) & PERSON_P31)
                )
            }
            hop2_qids = _collect_role_hints_and_neighbors(
                person_entities,
                props=PERSON_NEIGHBOR_PROPS,
                seen=seen_qids,
                role_hints=role_hints,
                limit=remaining_budget,
            )
            if hop2_qids:
                hop2_entities = await wd.fetch_entities(hop2_qids)
                raw_entities.update(hop2_entities)

        # 5. Enrich with Wikipedia summaries & revision permalinks
        wikipedia_summaries: dict[str, WikipediaSummary] = {}
        if seed_config.fetch.enrich_wikipedia:
            titles = _collect_wiki_titles(raw_entities, seed_config.fetch.language)
            if titles:
                wikipedia_summaries = await wp.fetch_summaries(titles)

        # 6. Persist immutable raw snapshot on disk
        snapshot_dir = store.save_raw_snapshot(
            "wikidata",
            raw_entities,
            wikipedia_summaries,
            metadata={
                "mode": "ingest",
                "seed_name": seed_config.name,
                "language": seed_config.fetch.language,
                "seed_types": seed_types,
                "role_hints": role_hints,
            },
            run_id=run_id,
        )

        # 7. Polars transform + append-only Hive-partitioned Parquet batch write
        transformed = transform_wikidata_snapshot(
            raw_entities,
            wikipedia_summaries=wikipedia_summaries,
            seed_types=seed_types,
            role_hints=role_hints,
            language=seed_config.fetch.language,
            fetched_at=datetime.now(UTC),
        )
        merged = store.append_batch(transformed, run_id=snapshot_dir.name)

        return IngestResult(
            raw_snapshot_dir=snapshot_dir,
            dataset=merged,
            fetched_entity_count=len(raw_entities),
            wikipedia_summary_count=len(wikipedia_summaries),
        )
    finally:
        if owns_wd:
            await wd.aclose()
        if owns_wp:
            await wp.aclose()


def run_transform(
    store: ParquetStore,
    *,
    run_dir: Path | None = None,
    overwrite: bool = False,
) -> TransformedDataset:
    """Re-transform a saved raw snapshot offline with Polars into Parquet tables."""
    target_dir = run_dir or store.latest_raw_snapshot("wikidata")
    if target_dir is None or not target_dir.exists():
        raise FileNotFoundError(
            f"No raw Wikidata snapshots found under {store.raw_dir / 'wikidata'}"
        )

    raw_entities, wikipedia_summaries, metadata = store.load_raw_snapshot(target_dir)
    transformed = transform_wikidata_snapshot(
        raw_entities,
        wikipedia_summaries=wikipedia_summaries,
        seed_types=metadata.get("seed_types"),
        role_hints=metadata.get("role_hints"),
        language=metadata.get("language", "en"),
        fetched_at=datetime.now(UTC),
    )
    if overwrite:
        store.write_dataset(transformed)
        return transformed
    return store.append_batch(transformed, run_id=f"retransform_{target_dir.name}")


async def run_refresh(
    fetch_config: FetchConfig,
    store: ParquetStore,
    *,
    force: bool = False,
    wikidata_client: WikidataClient | None = None,
    wikipedia_client: WikipediaClient | None = None,
    run_id: str | None = None,
) -> RefreshResult:
    """Check catalog revisions via Wikidata `props=info` and refresh only stale QIDs."""
    catalog = store.read_catalog()
    if catalog.height == 0:
        return RefreshResult(
            checked_count=0,
            changed_count=0,
            missing_count=0,
            raw_snapshot_dir=None,
            dataset=store.read_dataset(),
        )

    active_rows = catalog.filter(
        (pl.col("source_name") == "wikidata") & (pl.col("status") != "missing")
    )
    if active_rows.height == 0:
        return RefreshResult(
            checked_count=0,
            changed_count=0,
            missing_count=0,
            raw_snapshot_dir=None,
            dataset=store.read_dataset(),
        )

    tracked: dict[str, tuple[str | None, str, str]] = {}
    for row in active_rows.iter_rows(named=True):
        tracked[row["external_id"]] = (
            row["revision_id"],
            row["entity_id"],
            row["entity_type"],
        )

    owns_wd = wikidata_client is None
    owns_wp = wikipedia_client is None
    wd = wikidata_client or WikidataClient(fetch_config)
    wp = wikipedia_client or WikipediaClient(fetch_config)

    try:
        revisions = await wd.fetch_revisions(list(tracked.keys()))
        changed_qids: list[str] = []
        missing_count = 0
        for qid, (stored_rev, _, _) in tracked.items():
            info = revisions.get(qid)
            if info is None:
                continue
            if info.missing:
                missing_count += 1
                changed_qids.append(qid)
            elif (
                force
                or info.redirected_to is not None
                or info.revision_id != stored_rev
            ):
                changed_qids.append(qid)

        if not changed_qids:
            return RefreshResult(
                checked_count=len(tracked),
                changed_count=0,
                missing_count=0,
                raw_snapshot_dir=None,
                dataset=store.read_dataset(),
            )

        raw_entities = await wd.fetch_entities(changed_qids)
        wikipedia_summaries: dict[str, WikipediaSummary] = {}
        if fetch_config.enrich_wikipedia:
            titles = _collect_wiki_titles(raw_entities, fetch_config.language)
            if titles:
                wikipedia_summaries = await wp.fetch_summaries(titles)

        seed_types = {qid: etype for qid, (_, _, etype) in tracked.items()}
        known_entities = {qid: (eid, etype) for qid, (_, eid, etype) in tracked.items()}

        snapshot_id = (
            run_id or f"{datetime.now(UTC).strftime('%Y%m%dT%H%M%SZ')}_refresh"
        )
        snapshot_dir = store.save_raw_snapshot(
            "wikidata",
            raw_entities,
            wikipedia_summaries,
            metadata={
                "mode": "refresh",
                "language": fetch_config.language,
                "seed_types": seed_types,
            },
            run_id=snapshot_id,
        )

        transformed = transform_wikidata_snapshot(
            raw_entities,
            wikipedia_summaries=wikipedia_summaries,
            seed_types=seed_types,
            known_entities=known_entities,
            language=fetch_config.language,
            fetched_at=datetime.now(UTC),
        )
        merged = store.append_batch(transformed, run_id=snapshot_dir.name)

        return RefreshResult(
            checked_count=len(tracked),
            changed_count=len(changed_qids),
            missing_count=missing_count,
            raw_snapshot_dir=snapshot_dir,
            dataset=merged,
        )
    finally:
        if owns_wd:
            await wd.aclose()
        if owns_wp:
            await wp.aclose()
