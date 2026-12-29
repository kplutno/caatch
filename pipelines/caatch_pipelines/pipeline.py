"""Smart incremental ingestion, offline re-transformation, and TTL-aware refresh."""

from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any

import polars as pl

from caatch_pipelines.config import FetchConfig, SeedConfig
from caatch_pipelines.publications import fetch_rss_publications
from caatch_pipelines.sources.base import WikipediaSummary
from caatch_pipelines.sources.gdelt import GdeltClient, normalize_entity_name
from caatch_pipelines.sources.sejm import SejmClient
from caatch_pipelines.sources.wikidata import (
    EVENT_NEIGHBOR_PROPS,
    ORG_NEIGHBOR_PROPS,
    PERSON_NEIGHBOR_PROPS,
    PLACE_NEIGHBOR_PROPS,
    WikidataClient,
    extract_claim_qids,
)
from caatch_pipelines.sources.wikipedia import WikipediaClient
from caatch_pipelines.state import SyncStateStore
from caatch_pipelines.storage import ParquetStore
from caatch_pipelines.transform import (
    TransformedDataset,
    transform_wikidata_snapshot,
)


@dataclass
class IngestResult:
    raw_snapshot_dir: Path | None
    dataset: TransformedDataset
    fetched_entity_count: int
    skipped_cached_count: int
    wikipedia_summary_count: int
    filter_summary: str = "WORLD"
    gdelt_slices_fetched: int = 0
    gdelt_events_count: int = 0


@dataclass
class RefreshResult:
    checked_count: int
    skipped_fresh_count: int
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
    org_props = {"P463", "P102", "P108", "P664"}
    event_props = {"P1344"}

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
                elif prop in event_props:
                    role_hints.setdefault(qid, "event")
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


def _catalog_index(
    store: ParquetStore,
) -> tuple[dict[str, str | None], dict[str, tuple[str, str]]]:
    """Return (qid -> revision_id, qid -> (entity_id, entity_type)) from catalog."""
    catalog = store.read_catalog()
    if catalog.height == 0:
        return {}, {}
    active = catalog.filter(
        (pl.col("source_name") == "wikidata") & (pl.col("status") != "missing")
    )
    stored_revs: dict[str, str | None] = {}
    known_entities: dict[str, tuple[str, str]] = {}
    for row in active.iter_rows(named=True):
        qid = row["external_id"]
        stored_revs[qid] = row["revision_id"]
        known_entities[qid] = (row["entity_id"], row["entity_type"])
    return stored_revs, known_entities


def _known_entities_by_name(store: ParquetStore) -> dict[tuple[str, str], str]:
    """Build (entity_type, normalized_name) -> entity_id lookup for cross-source linking."""
    df = store.scan_entities().select("id", "entity_type", "name").collect()
    lookup: dict[tuple[str, str], str] = {}
    for row in df.iter_rows(named=True):
        norm = normalize_entity_name(str(row["name"]))
        if norm:
            lookup.setdefault((str(row["entity_type"]), norm), str(row["id"]))
    return lookup


async def run_ingest(
    seed_config: SeedConfig,
    store: ParquetStore,
    *,
    incremental: bool = True,
    check_updates: bool = False,
    wikidata_client: WikidataClient | None = None,
    wikipedia_client: WikipediaClient | None = None,
    gdelt_client: GdeltClient | None = None,
    run_id: str | None = None,
) -> IngestResult:
    """Fetch new (or full) entities using configured filters into partitioned Parquet.

    Supports composable geographic/temporal filters (`seed_config.filter`) across
    Wikidata SPARQL discovery and GDELT 2.0 live news feeds, with per-filter
    watermarks so expanding filters later never loses track of earlier slices.
    """
    owns_wd = wikidata_client is None
    owns_wp = wikipedia_client is None
    owns_gdelt = gdelt_client is None
    wd = wikidata_client or WikidataClient(seed_config.fetch)
    wp = wikipedia_client or WikipediaClient(seed_config.fetch)
    gd = gdelt_client or GdeltClient(seed_config.fetch)
    sync_state = SyncStateStore(store.state_dir)
    resolved_filter = seed_config.filter.resolve()
    sparql_wm_key = f"{seed_config.name}:{resolved_filter.fingerprint()}"
    gdelt_wm_key = f"gdelt:{resolved_filter.fingerprint()}"

    try:
        stored_revs, known_entities = _catalog_index(store) if incremental else ({}, {})
        run_started_at = datetime.now(UTC)

        # 1. Build seed list and explicit type hints (filter + watermark-aware SPARQL)
        seed_types: dict[str, str] = {}
        sparql_since = (
            sync_state.get_sparql_watermark(sparql_wm_key) if incremental else None
        )
        discovered_events = await wd.discover_events_sparql(
            seed_config.sparql_discovery,
            modified_since=sparql_since,
            resolved_filter=resolved_filter,
        )
        discovered_leaders = (
            await wd.discover_leaders_sparql(
                resolved_filter=resolved_filter,
                limit=min(600, max(150, seed_config.sparql_discovery.limit // 2)),
            )
            if seed_config.sparql_discovery.enabled
            else []
        )
        for qid in [*seed_config.seed_events, *discovered_events]:
            seed_types[qid] = "event"
        for qid in [*seed_config.seed_persons, *discovered_leaders]:
            seed_types[qid] = "person"
        for qid in [
            *seed_config.seed_organizations,
            *sorted(resolved_filter.organization_qids),
        ]:
            seed_types[qid] = "organization"
        for qid in seed_config.seed_places:
            seed_types[qid] = "place"

        seed_qids = list(seed_types.keys())
        if not seed_qids and not seed_config.gdelt.enabled:
            if incremental and known_entities:
                if seed_config.sparql_discovery.enabled:
                    sync_state.set_sparql_watermark(sparql_wm_key, run_started_at)
                return IngestResult(
                    raw_snapshot_dir=None,
                    dataset=store.read_dataset(),
                    fetched_entity_count=0,
                    skipped_cached_count=len(known_entities),
                    wikipedia_summary_count=0,
                    filter_summary=resolved_filter.summary(),
                )
            raise ValueError("Seed configuration produced zero QIDs to ingest.")

        snapshot_dir: Path | None = None
        fetched_wd_count = 0
        wikipedia_summary_count = 0
        skipped_cached = 0

        # 2. Separate unseen seeds from already-cataloged seeds
        if seed_qids:
            if incremental:
                new_seed_qids = [q for q in seed_qids if q not in stored_revs]
                cached_seed_qids = [q for q in seed_qids if q in stored_revs]
                stale_seed_qids: list[str] = []
                if check_updates and cached_seed_qids:
                    revs = await wd.fetch_revisions(cached_seed_qids)
                    for qid in cached_seed_qids:
                        info = revs.get(qid)
                        if info and (
                            info.missing
                            or info.redirected_to is not None
                            or info.revision_id != stored_revs.get(qid)
                        ):
                            stale_seed_qids.append(qid)
                qids_to_fetch = [*new_seed_qids, *stale_seed_qids]
                skipped_cached = len(cached_seed_qids) - len(stale_seed_qids)
            else:
                qids_to_fetch = seed_qids
                skipped_cached = 0

            if qids_to_fetch:
                # 3. Fetch only new/stale seed entities
                raw_entities = await wd.fetch_entities(qids_to_fetch)
                seen_qids: set[str] = (
                    set(stored_revs.keys())
                    | set(raw_entities.keys())
                    | {str(e.get("id")) for e in raw_entities.values() if e.get("id")}
                )
                role_hints: dict[str, str] = {}
                remaining_budget = seed_config.fetch.max_neighbor_entities

                # 4. Hop 1: hydrate unseen neighbors referenced by newly fetched seeds (events, people, orgs, places)
                if remaining_budget > 0:
                    hop1_props = tuple(
                        dict.fromkeys(
                            (
                                *EVENT_NEIGHBOR_PROPS,
                                *PERSON_NEIGHBOR_PROPS,
                                *ORG_NEIGHBOR_PROPS,
                                *PLACE_NEIGHBOR_PROPS,
                            )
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

                # 5. Hop 2: hydrate memberships/events of newly discovered people + locations of discovered events/orgs
                if (
                    seed_config.fetch.hydrate_person_memberships
                    and remaining_budget > 0
                ):
                    hop2_qids = _collect_role_hints_and_neighbors(
                        raw_entities,
                        props=tuple(
                            dict.fromkeys(
                                (
                                    *PERSON_NEIGHBOR_PROPS,
                                    *EVENT_NEIGHBOR_PROPS,
                                    *ORG_NEIGHBOR_PROPS,
                                )
                            )
                        ),
                        seen=seen_qids,
                        role_hints=role_hints,
                        limit=remaining_budget,
                    )
                    if hop2_qids:
                        hop2_entities = await wd.fetch_entities(hop2_qids)
                        raw_entities.update(hop2_entities)

                # 6. Enrich newly fetched entities with Wikipedia summaries & permalinks
                wikipedia_summaries: dict[str, WikipediaSummary] = {}
                if seed_config.fetch.enrich_wikipedia:
                    titles = _collect_wiki_titles(
                        raw_entities, seed_config.fetch.language
                    )
                    if titles:
                        wikipedia_summaries = await wp.fetch_summaries(titles)

                # 7. Persist immutable raw delta snapshot on disk
                snapshot_dir = store.save_raw_snapshot(
                    "wikidata",
                    raw_entities,
                    wikipedia_summaries,
                    metadata={
                        "mode": "ingest_incremental" if incremental else "ingest_full",
                        "seed_name": seed_config.name,
                        "filter": resolved_filter.summary(),
                        "language": seed_config.fetch.language,
                        "seed_types": seed_types,
                        "role_hints": role_hints,
                    },
                    run_id=run_id,
                )

                # 8. Polars transform (linking against known_entities) + append-only Parquet write
                transformed = transform_wikidata_snapshot(
                    raw_entities,
                    wikipedia_summaries=wikipedia_summaries,
                    seed_types=seed_types,
                    role_hints=role_hints,
                    known_entities=known_entities if incremental else None,
                    language=seed_config.fetch.language,
                    fetched_at=datetime.now(UTC),
                )
                store.append_batch(transformed, run_id=snapshot_dir.name)
                fetched_wd_count = len(raw_entities)
                wikipedia_summary_count = len(wikipedia_summaries)

            if seed_config.sparql_discovery.enabled:
                sync_state.set_sparql_watermark(sparql_wm_key, run_started_at)

        # 9. Official Sejm RP Open Data API (Polish Parliament MPs, clubs, committees, sittings)
        if seed_config.sejm.enabled and resolved_filter.matches_country(iso2="PL"):
            known_by_name = _known_entities_by_name(store)
            async with SejmClient(
                seed_config.fetch, wikipedia_client=wp
            ) as sejm_client:
                sejm_res = await sejm_client.fetch_dataset(
                    seed_config.sejm,
                    known_by_name=known_by_name,
                    fetched_at=datetime.now(UTC),
                )
            if (
                sejm_res.dataset.entities.height > 0
                or sejm_res.dataset.connections.height > 0
            ):
                sejm_run_id = (
                    f"{run_id or datetime.now(UTC).strftime('%Y%m%dT%H%M%SZ')}_sejm"
                )
                store.append_batch(sejm_res.dataset, run_id=sejm_run_id)

        # 10. Optional GDELT 2.0 filtered live news events + GKG entities
        gdelt_slices = 0
        gdelt_events = 0
        if seed_config.gdelt.enabled:
            after_ts = (
                sync_state.get_gdelt_watermark(gdelt_wm_key) if incremental else None
            )
            known_by_name = _known_entities_by_name(store)
            gdelt_res = await gd.fetch_filtered_dataset(
                seed_config.gdelt,
                resolved_filter,
                after_ts=after_ts,
                known_by_name=known_by_name,
                fetched_at=datetime.now(UTC),
            )
            gdelt_slices = gdelt_res.slices_fetched
            gdelt_events = gdelt_res.matched_events
            if (
                gdelt_res.dataset.entities.height > 0
                or gdelt_res.dataset.connections.height > 0
                or gdelt_res.dataset.sources.height > 0
            ):
                gdelt_run_id = (
                    f"{run_id or datetime.now(UTC).strftime('%Y%m%dT%H%M%SZ')}_gdelt"
                )
                store.append_batch(gdelt_res.dataset, run_id=gdelt_run_id)
            if gdelt_res.latest_slice_ts:
                sync_state.set_gdelt_watermark(gdelt_wm_key, gdelt_res.latest_slice_ts)

        # 11. Quality RSS/Atom Publications (EU institutions, Poland, Europe, US newsrooms)
        if seed_config.publications.enabled and seed_config.publications.rss_feeds:
            known_by_name = _known_entities_by_name(store)
            rss_ds = await fetch_rss_publications(
                seed_config.publications.rss_feeds,
                fetch_config=seed_config.fetch,
                known_by_name=known_by_name,
                max_items_per_feed=seed_config.publications.max_items_per_feed,
                fetched_at=datetime.now(UTC),
                create_events=True,
            )
            if (
                rss_ds.entities.height > 0
                or rss_ds.connections.height > 0
                or rss_ds.sources.height > 0
            ):
                rss_run_id = (
                    f"{run_id or datetime.now(UTC).strftime('%Y%m%dT%H%M%SZ')}_rss"
                )
                store.append_batch(rss_ds, run_id=rss_run_id)

        merged = store.read_dataset()
        return IngestResult(
            raw_snapshot_dir=snapshot_dir,
            dataset=merged,
            fetched_entity_count=fetched_wd_count,
            skipped_cached_count=skipped_cached,
            wikipedia_summary_count=wikipedia_summary_count,
            filter_summary=resolved_filter.summary(),
            gdelt_slices_fetched=gdelt_slices,
            gdelt_events_count=gdelt_events,
        )
    finally:
        if owns_wd:
            await wd.aclose()
        if owns_wp:
            await wp.aclose()
        if owns_gdelt:
            await gd.aclose()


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
    stale_after_days: float | None = None,
    force: bool = False,
    wikidata_client: WikidataClient | None = None,
    wikipedia_client: WikipediaClient | None = None,
    run_id: str | None = None,
) -> RefreshResult:
    """Check catalog revisions via Wikidata `props=info` and refresh only stale QIDs.

    When `stale_after_days` is set (and `force=False`), skips revision checks for
    entities fetched more recently than the TTL threshold.
    """
    catalog = store.read_catalog()
    if catalog.height == 0:
        return RefreshResult(
            checked_count=0,
            skipped_fresh_count=0,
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
            skipped_fresh_count=0,
            changed_count=0,
            missing_count=0,
            raw_snapshot_dir=None,
            dataset=store.read_dataset(),
        )

    now = datetime.now(UTC)
    cutoff = (
        now - timedelta(days=stale_after_days)
        if stale_after_days is not None and not force
        else None
    )

    all_tracked: dict[str, tuple[str | None, str, str]] = {}
    qids_to_check: list[str] = []
    skipped_fresh = 0
    for row in active_rows.iter_rows(named=True):
        qid = row["external_id"]
        all_tracked[qid] = (row["revision_id"], row["entity_id"], row["entity_type"])
        last_fetched: datetime | None = row["last_fetched_at"]
        if cutoff is not None and last_fetched is not None and last_fetched >= cutoff:
            skipped_fresh += 1
        else:
            qids_to_check.append(qid)

    if not qids_to_check:
        return RefreshResult(
            checked_count=0,
            skipped_fresh_count=skipped_fresh,
            changed_count=0,
            missing_count=0,
            raw_snapshot_dir=None,
            dataset=store.read_dataset(),
        )

    owns_wd = wikidata_client is None
    owns_wp = wikipedia_client is None
    wd = wikidata_client or WikidataClient(fetch_config)
    wp = wikipedia_client or WikipediaClient(fetch_config)

    try:
        revisions = await wd.fetch_revisions(qids_to_check)
        changed_qids: list[str] = []
        missing_count = 0
        for qid in qids_to_check:
            stored_rev, _, _ = all_tracked[qid]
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
                checked_count=len(qids_to_check),
                skipped_fresh_count=skipped_fresh,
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

        seed_types = {qid: etype for qid, (_, _, etype) in all_tracked.items()}
        known_entities = {
            qid: (eid, etype) for qid, (_, eid, etype) in all_tracked.items()
        }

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
            checked_count=len(qids_to_check),
            skipped_fresh_count=skipped_fresh,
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
