"""Sturdy continuous runner: streaming direct-to-sink, exponential backoff, watch daemon & backfill."""

import asyncio
import logging
import os
import signal
import time
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta

import httpx
import polars as pl

from caatch_ingestion.config import SeedConfig
from caatch_ingestion.loader import (
    fetch_existing_entity_name_index,
    load_parquet_to_database,
)
from caatch_ingestion.pipeline import _known_entities_by_name, run_ingest
from caatch_ingestion.precompute import _emit_ecs_pipeline_log, run_ingestion_precompute
from caatch_ingestion.publications import fetch_rss_publications
from caatch_ingestion.retry import RetryPolicy, retry_async
from caatch_ingestion.sinks import DataSink, SinkMetrics, build_sink
from caatch_ingestion.sources.gdelt import (
    GdeltClient,
    generate_slice_timestamps,
    generate_slice_timestamps_for_window,
)
from caatch_ingestion.state import SyncStateStore
from caatch_ingestion.storage import ParquetStore
from caatch_ingestion.transform import TransformedDataset

logger = logging.getLogger("caatch_ingestion.runner")


@dataclass(frozen=True)
class StreamCycleResult:
    filter_summary: str
    sink_name: str
    slices_processed: int
    slices_failed: int
    backfill_slices_processed: int
    events_matched: int
    entities_emitted: int
    connections_emitted: int
    sources_emitted: int
    latest_watermark: str | None


async def trigger_backend_pipeline(
    url: str,
    *,
    params: dict[str, str] | None = None,
    retry_policy: RetryPolicy,
    timeout_seconds: float = 300.0,
) -> dict[str, object]:
    """POST to any backend maintenance/calculation pipeline endpoint with backoff + jitter."""
    headers: dict[str, str] = {}
    service_token = os.getenv("INTERNAL_SERVICE_TOKEN", "").strip()
    if service_token:
        headers["X-Internal-Service-Token"] = service_token
    async with httpx.AsyncClient(timeout=timeout_seconds, headers=headers) as client:

        async def _post() -> dict[str, object]:
            resp = await client.post(url, params=params)
            if resp.status_code == 429 or resp.status_code >= 500:
                resp.raise_for_status()
            resp.raise_for_status()
            data: dict[str, object] = resp.json()
            return data

        return await retry_async(
            _post,
            policy=retry_policy,
            retry_on=(httpx.HTTPError, httpx.TimeoutException),
        )


async def trigger_weight_refresh(
    refresh_url: str,
    *,
    retry_policy: RetryPolicy,
    stale_after_hours: float | None = None,
    batch_size: int = 5000,
) -> dict[str, object]:
    """POST to backend `/api/system/refresh-weights` with exponential backoff + jitter."""
    params: dict[str, str] = {"batch_size": str(batch_size)}
    if stale_after_hours is not None:
        params["stale_after_hours"] = str(stale_after_hours)
    return await trigger_backend_pipeline(
        refresh_url, params=params, retry_policy=retry_policy
    )


async def trigger_score_recompute(
    recompute_url: str, *, retry_policy: RetryPolicy
) -> bool:
    """POST to backend `/api/system/recompute-scores` (or `/refresh-weights`) with backoff."""
    try:
        await trigger_weight_refresh(recompute_url, retry_policy=retry_policy)
        return True
    except (httpx.HTTPError, httpx.TimeoutException) as exc:
        logger.warning("Weight refresh failed after retries: %s", exc)
        return False


async def trigger_event_clustering(
    cluster_url: str, *, retry_policy: RetryPolicy
) -> bool:
    """POST to backend `/api/system/jobs/cluster_events` (or `/cluster-events`) after ingest."""
    try:
        await trigger_backend_pipeline(cluster_url, retry_policy=retry_policy)
        return True
    except (httpx.HTTPError, httpx.TimeoutException) as exc:
        logger.warning("Event clustering trigger failed after retries: %s", exc)
        return False


async def _stream_slice_list(
    slices: list[str],
    *,
    gdelt_client: GdeltClient,
    cfg: SeedConfig,
    sink: DataSink,
    store: ParquetStore,
    sync_state: SyncStateStore,
    gdelt_wm_key: str,
    known_by_name: dict[tuple[str, str], str],
    retry_policy: RetryPolicy,
    advance_watermark: bool,
) -> tuple[int, int, int, SinkMetrics, str | None]:
    """Stream GDELT slices one-by-one into `sink` in constant O(slice) memory."""
    resolved = cfg.filter.resolve()
    processed = 0
    failed = 0
    total_events = 0
    ent_total = 0
    conn_total = 0
    src_total = 0
    last_good_ts: str | None = None

    for ts in slices:
        try:
            dataset, matched = await retry_async(
                lambda slice_ts=ts: gdelt_client.fetch_single_slice_dataset(  # type: ignore[misc]
                    slice_ts,
                    cfg.gdelt,
                    resolved,
                    known_by_name=known_by_name,
                    fetched_at=datetime.now(UTC),
                ),
                policy=retry_policy,
            )
            metrics = await retry_async(
                lambda ds=dataset, slice_ts=ts: sink.emit(  # type: ignore[misc]
                    ds, batch_id=f"gdelt_{slice_ts}"
                ),
                policy=retry_policy,
            )
            # Update in-memory name map for subsequent slices without re-scanning Parquet
            for row in dataset.entities.select("id", "entity_type", "name").iter_rows(
                named=True
            ):
                known_by_name.setdefault(
                    (str(row["entity_type"]), str(row["name"]).lower()), str(row["id"])
                )

            processed += 1
            total_events += matched
            ent_total += metrics.entities_written
            conn_total += metrics.connections_written
            src_total += metrics.sources_written
            last_good_ts = ts

            if advance_watermark:
                sync_state.set_gdelt_watermark(gdelt_wm_key, ts)
        except Exception as exc:  # noqa: BLE001
            failed += 1
            logger.warning("Slice %s failed after retries: %s", ts, exc)
            # Record exact failed 15-min slice so the next run automatically backfills it
            slice_dt = datetime.strptime(ts, "%Y%m%d%H%M%S").replace(tzinfo=UTC)
            prev_ts = (slice_dt - timedelta(minutes=15)).strftime("%Y%m%d%H%M%S")
            sync_state.record_pending_backfill(
                source="gdelt",
                filter_key=gdelt_wm_key,
                window_start=prev_ts,
                window_end=ts,
                error=str(exc),
            )

    return (
        processed,
        failed,
        total_events,
        SinkMetrics(ent_total, conn_total, src_total),
        last_good_ts,
    )


async def run_backfill(
    cfg: SeedConfig,
    store: ParquetStore,
    *,
    sink_specs: list[str] | None = None,
    from_ts: str | None = None,
    to_ts: str | None = None,
    max_slices: int = 48,
    step_minutes: int = 15,
    concurrency: int = 1,
    retry_policy: RetryPolicy | None = None,
    gdelt_client: GdeltClient | None = None,
    database_url: str | None = None,
    recompute_url: str | None = None,
    cluster_events_url: str | None = None,
) -> StreamCycleResult:
    """Drain failed/missed windows from `pending_backfills` or an explicit [from_ts, to_ts] range."""
    policy = retry_policy or RetryPolicy()
    resolved = cfg.filter.resolve()
    gdelt_wm_key = f"gdelt:{resolved.fingerprint()}"
    sync_state = SyncStateStore(store.state_dir)
    sink = build_sink(sink_specs, store=store, retry_policy=policy)
    owns_gdelt = gdelt_client is None
    gd = gdelt_client or GdeltClient(cfg.fetch, retry_policy=policy)

    try:
        known_by_name = _known_entities_by_name(store)
        if database_url:
            try:
                db_names = await fetch_existing_entity_name_index(database_url)
                known_by_name = {**known_by_name, **db_names}
            except Exception as exc:  # noqa: BLE001
                logger.warning("Could not seed name index from DB: %s", exc)
        total_processed = 0
        total_failed = 0
        total_events = 0
        ent_total = 0
        conn_total = 0
        src_total = 0
        last_ts: str | None = sync_state.get_gdelt_watermark(gdelt_wm_key)

        if from_ts and to_ts:
            slices = generate_slice_timestamps_for_window(
                from_ts,
                to_ts,
                max_slices=max_slices,
                step_minutes=step_minutes,
            )
            if concurrency > 1 and len(slices) > 1:
                sem = asyncio.Semaphore(concurrency)

                async def _fetch_one(
                    ts: str,
                ) -> tuple[str, TransformedDataset | None, int, str | None]:
                    async with sem:
                        try:
                            ds, matched = await gd.fetch_single_slice_dataset(
                                ts,
                                cfg.gdelt,
                                resolved,
                                known_by_name=known_by_name,
                            )
                            return ts, ds, matched, None
                        except Exception as exc:  # noqa: BLE001
                            return ts, None, 0, str(exc)

                chunk_size = max(concurrency * 2, 12)
                for offset in range(0, len(slices), chunk_size):
                    batch_ts = slices[offset : offset + chunk_size]
                    results = await asyncio.gather(*(_fetch_one(ts) for ts in batch_ts))
                    ent_frames: list[pl.DataFrame] = []
                    conn_frames: list[pl.DataFrame] = []
                    src_frames: list[pl.DataFrame] = []
                    cat_frames: list[pl.DataFrame] = []
                    for ts, ds, matched, err in results:
                        if err is not None or ds is None:
                            total_failed += 1
                            continue
                        total_processed += 1
                        total_events += matched
                        if ds.entities.height > 0:
                            ent_frames.append(ds.entities)
                        if ds.connections.height > 0:
                            conn_frames.append(ds.connections)
                        if ds.sources.height > 0:
                            src_frames.append(ds.sources)
                        if ds.catalog.height > 0:
                            cat_frames.append(ds.catalog)
                        if last_ts is None or ts > last_ts:
                            last_ts = ts
                    if ent_frames or conn_frames or src_frames:
                        from caatch_ingestion.schemas import (
                            CATALOG_SCHEMA,
                            CONNECTION_SCHEMA,
                            ENTITY_SCHEMA,
                            SOURCE_SCHEMA,
                            empty_frame,
                        )

                        merged_ds = TransformedDataset(
                            entities=pl.concat(ent_frames, how="vertical")
                            .sort("updated_at")
                            .unique(subset=["id"], keep="last")
                            if ent_frames
                            else empty_frame(ENTITY_SCHEMA),
                            connections=pl.concat(conn_frames, how="vertical")
                            .sort("updated_at")
                            .unique(subset=["id"], keep="last")
                            if conn_frames
                            else empty_frame(CONNECTION_SCHEMA),
                            sources=pl.concat(src_frames, how="vertical")
                            .sort("fetched_at")
                            .unique(subset=["id"], keep="last")
                            if src_frames
                            else empty_frame(SOURCE_SCHEMA),
                            catalog=pl.concat(cat_frames, how="vertical")
                            .sort("last_fetched_at")
                            .unique(subset=["source_name", "external_id"], keep="last")
                            if cat_frames
                            else empty_frame(CATALOG_SCHEMA),
                        )
                        m = await sink.emit(
                            merged_ds, batch_id=f"backfill_{batch_ts[0]}_{batch_ts[-1]}"
                        )
                        ent_total += m.entities_written
                        conn_total += m.connections_written
                        src_total += m.sources_written
            else:
                proc, fail, evs, m, good_ts = await _stream_slice_list(
                    slices,
                    gdelt_client=gd,
                    cfg=cfg,
                    sink=sink,
                    store=store,
                    sync_state=sync_state,
                    gdelt_wm_key=gdelt_wm_key,
                    known_by_name=known_by_name,
                    retry_policy=policy,
                    advance_watermark=False,
                )
                total_processed += proc
                total_failed += fail
                total_events += evs
                ent_total += m.entities_written
                conn_total += m.connections_written
                src_total += m.sources_written
                if good_ts and (last_ts is None or good_ts > last_ts):
                    last_ts = good_ts
        else:
            # 1. Drain persisted failed windows oldest-first
            budget = max_slices
            for pending in sync_state.list_pending_backfills(
                source="gdelt", filter_key=gdelt_wm_key
            ):
                if budget <= 0:
                    break
                win_slices = generate_slice_timestamps_for_window(
                    str(pending["window_start"]),
                    str(pending["window_end"]),
                    max_slices=budget,
                )
                if not win_slices:
                    sync_state.remove_pending_backfill(str(pending["id"]))
                    continue
                proc, fail, evs, m, good_ts = await _stream_slice_list(
                    win_slices,
                    gdelt_client=gd,
                    cfg=cfg,
                    sink=sink,
                    store=store,
                    sync_state=sync_state,
                    gdelt_wm_key=gdelt_wm_key,
                    known_by_name=known_by_name,
                    retry_policy=policy,
                    advance_watermark=False,
                )
                budget -= len(win_slices)
                total_processed += proc
                total_failed += fail
                total_events += evs
                ent_total += m.entities_written
                conn_total += m.connections_written
                src_total += m.sources_written
                if fail == 0:
                    sync_state.remove_pending_backfill(str(pending["id"]))
                if good_ts and (last_ts is None or good_ts > last_ts):
                    last_ts = good_ts

            # 2. Catch up any watermark outage gap (last_watermark -> latest_ts)
            if budget > 0:
                latest_ts = await gd.fetch_latest_timestamp()
                wm = sync_state.get_gdelt_watermark(gdelt_wm_key)
                if latest_ts and wm and wm < latest_ts:
                    gap_slices = generate_slice_timestamps_for_window(
                        wm, latest_ts, max_slices=budget
                    )
                    proc, fail, evs, m, good_ts = await _stream_slice_list(
                        gap_slices,
                        gdelt_client=gd,
                        cfg=cfg,
                        sink=sink,
                        store=store,
                        sync_state=sync_state,
                        gdelt_wm_key=gdelt_wm_key,
                        known_by_name=known_by_name,
                        retry_policy=policy,
                        advance_watermark=True,
                    )
                    total_processed += proc
                    total_failed += fail
                    total_events += evs
                    ent_total += m.entities_written
                    conn_total += m.connections_written
                    src_total += m.sources_written
                    if good_ts:
                        last_ts = good_ts

        if (
            database_url
            and database_url.startswith(("cockroachdb", "postgresql"))
            and (ent_total > 0 or conn_total > 0)
        ):
            try:
                pc = await run_ingestion_precompute(
                    database_url,
                    drain_queue=True,
                    cluster_unembedded=True,
                    lookback_hours=72.0,
                    max_publications=500,
                    max_events_to_embed=400,
                    max_people_storylines=100,
                    limit_event_projections=250,
                    limit_person_projections=250,
                )
                logger.info(
                    "In-ingestion precompute complete: pubs_emb=%d links=%d ev_proj=%d person_proj=%d (%.1fms)",
                    pc.publications_embedded,
                    pc.event_links_created,
                    pc.event_projections_written,
                    pc.person_projections_written,
                    pc.duration_ms,
                )
            except Exception as exc:  # noqa: BLE001
                logger.warning("In-ingestion precompute skipped/failed: %s", exc)
        elif cluster_events_url and (ent_total > 0 or conn_total > 0):
            await trigger_event_clustering(cluster_events_url, retry_policy=policy)

        if recompute_url and (ent_total > 0 or conn_total > 0):
            await trigger_score_recompute(recompute_url, retry_policy=policy)

        return StreamCycleResult(
            filter_summary=resolved.summary(),
            sink_name=sink.name,
            slices_processed=total_processed,
            slices_failed=total_failed,
            backfill_slices_processed=total_processed,
            events_matched=total_events,
            entities_emitted=ent_total,
            connections_emitted=conn_total,
            sources_emitted=src_total,
            latest_watermark=last_ts,
        )
    finally:
        await sink.aclose()
        if owns_gdelt:
            await gd.aclose()


async def run_stream_cycle(
    cfg: SeedConfig,
    store: ParquetStore,
    *,
    sink_specs: list[str] | None = None,
    include_wikidata: bool = False,
    auto_backfill: bool = True,
    backfill_max_slices: int = 24,
    database_url: str | None = None,
    auto_load: bool = False,
    recompute_url: str | None = None,
    cluster_events_url: str | None = None,
    retry_policy: RetryPolicy | None = None,
    gdelt_client: GdeltClient | None = None,
) -> StreamCycleResult:
    """Execute one sturdy low-memory streaming ingestion cycle with auto-backfill."""
    t_cycle = time.perf_counter()
    policy = retry_policy or RetryPolicy()
    resolved = cfg.filter.resolve()
    gdelt_wm_key = f"gdelt:{resolved.fingerprint()}"
    job_key = f"stream:{cfg.name}:{resolved.fingerprint()}"
    sync_state = SyncStateStore(store.state_dir)

    effective_sinks = list(sink_specs or ["parquet"])
    if auto_load and database_url and database_url not in effective_sinks:
        effective_sinks.append(database_url)

    sink = build_sink(effective_sinks, store=store, retry_policy=policy)
    owns_gdelt = gdelt_client is None
    gd = gdelt_client or GdeltClient(cfg.fetch, retry_policy=policy)

    try:
        backfill_slices = 0
        ent_total = 0
        conn_total = 0
        src_total = 0
        total_events = 0
        total_processed = 0
        total_failed = 0

        # 1. Optional incremental Wikidata delta (retries with exponential backoff)
        if include_wikidata:
            wd_cfg = cfg.model_copy(deep=True)
            wd_cfg.gdelt.enabled = False
            wd_res = await retry_async(
                lambda: run_ingest(wd_cfg, store, incremental=True),
                policy=policy,
            )
            if auto_load and database_url and wd_res.fetched_entity_count > 0:
                await retry_async(
                    lambda: load_parquet_to_database(
                        store, database_url, incremental=True
                    ),
                    policy=policy,
                )

        known_by_name = _known_entities_by_name(store)
        if auto_load and database_url:
            try:
                db_names = await fetch_existing_entity_name_index(database_url)
                # Prefer canonical DB IDs (e.g. Wikidata QIDs) over fresh pod state
                known_by_name = {**known_by_name, **db_names}
            except Exception as exc:  # noqa: BLE001
                logger.warning("Could not seed name index from DB: %s", exc)

        # 2. Automatic backfill of previously failed slices before fetching live
        if auto_backfill and cfg.gdelt.enabled:
            pending = sync_state.list_pending_backfills(
                source="gdelt", filter_key=gdelt_wm_key
            )
            budget = backfill_max_slices
            for item in pending:
                if budget <= 0:
                    break
                win_slices = generate_slice_timestamps_for_window(
                    str(item["window_start"]),
                    str(item["window_end"]),
                    max_slices=budget,
                )
                if not win_slices:
                    sync_state.remove_pending_backfill(str(item["id"]))
                    continue
                proc, fail, evs, m, _ = await _stream_slice_list(
                    win_slices,
                    gdelt_client=gd,
                    cfg=cfg,
                    sink=sink,
                    store=store,
                    sync_state=sync_state,
                    gdelt_wm_key=gdelt_wm_key,
                    known_by_name=known_by_name,
                    retry_policy=policy,
                    advance_watermark=False,
                )
                budget -= len(win_slices)
                backfill_slices += proc
                total_processed += proc
                total_failed += fail
                total_events += evs
                ent_total += m.entities_written
                conn_total += m.connections_written
                src_total += m.sources_written
                if fail == 0:
                    sync_state.remove_pending_backfill(str(item["id"]))

        # 3. Stream live GDELT slices oldest-first so watermark advances monotonically
        latest_wm = sync_state.get_gdelt_watermark(gdelt_wm_key)
        if cfg.gdelt.enabled:
            latest_ts = await gd.fetch_latest_timestamp()
            if latest_ts:
                if latest_wm and latest_wm < latest_ts:
                    # Automatically bridges any outage gap up to max_slices per cycle!
                    live_slices = generate_slice_timestamps_for_window(
                        latest_wm, latest_ts, max_slices=cfg.gdelt.max_slices
                    )
                else:
                    newest_first = generate_slice_timestamps(
                        latest_ts,
                        lookback_hours=cfg.gdelt.lookback_hours,
                        max_slices=cfg.gdelt.max_slices,
                        after_ts=latest_wm,
                    )
                    live_slices = list(reversed(newest_first))

                if live_slices:
                    proc, fail, evs, m, good_ts = await _stream_slice_list(
                        live_slices,
                        gdelt_client=gd,
                        cfg=cfg,
                        sink=sink,
                        store=store,
                        sync_state=sync_state,
                        gdelt_wm_key=gdelt_wm_key,
                        known_by_name=known_by_name,
                        retry_policy=policy,
                        advance_watermark=True,
                    )
                    total_processed += proc
                    total_failed += fail
                    total_events += evs
                    ent_total += m.entities_written
                    conn_total += m.connections_written
                    src_total += m.sources_written
                    if good_ts:
                        latest_wm = good_ts

        # 4. Optional RSS/Atom Publication Engine feeds -> stream directly into sink
        if cfg.publications.enabled and cfg.publications.rss_feeds:
            rss_ds = await fetch_rss_publications(
                cfg.publications.rss_feeds,
                fetch_config=cfg.fetch,
                known_by_name=known_by_name,
                max_items_per_feed=cfg.publications.max_items_per_feed,
                retry_policy=policy,
                fetched_at=datetime.now(UTC),
                create_events=True,
            )
            if rss_ds.entities.height > 0 or rss_ds.connections.height > 0:
                rss_metrics = await retry_async(
                    lambda: sink.emit(
                        rss_ds,
                        batch_id=f"rss_{datetime.now(UTC).strftime('%Y%m%dT%H%M%SZ')}",
                    ),
                    policy=policy,
                )
                ent_total += rss_metrics.entities_written
                conn_total += rss_metrics.connections_written
                src_total += rss_metrics.sources_written

        if (
            auto_load
            and database_url
            and database_url.startswith(("cockroachdb", "postgresql"))
            and (ent_total > 0 or conn_total > 0)
        ):
            try:
                pc = await run_ingestion_precompute(
                    database_url,
                    drain_queue=True,
                    cluster_unembedded=True,
                    lookback_hours=72.0,
                    max_publications=500,
                    max_events_to_embed=400,
                    max_people_storylines=100,
                    limit_event_projections=250,
                    limit_person_projections=250,
                )
                logger.info(
                    "In-ingestion precompute complete: pubs_emb=%d links=%d ev_proj=%d person_proj=%d (%.1fms)",
                    pc.publications_embedded,
                    pc.event_links_created,
                    pc.event_projections_written,
                    pc.person_projections_written,
                    pc.duration_ms,
                )
            except Exception as exc:  # noqa: BLE001
                logger.warning("In-ingestion precompute skipped/failed: %s", exc)
        elif cluster_events_url and (ent_total > 0 or conn_total > 0):
            await trigger_event_clustering(cluster_events_url, retry_policy=policy)

        if recompute_url and (ent_total > 0 or conn_total > 0):
            await trigger_score_recompute(recompute_url, retry_policy=policy)

        sync_state.record_run_outcome(
            job_key,
            success=total_failed == 0,
            error=f"{total_failed} slice(s) queued for backfill"
            if total_failed > 0
            else None,
        )
        _emit_ecs_pipeline_log(
            "ingest_stream",
            stats={
                "duration_ms": round((time.perf_counter() - t_cycle) * 1000.0, 2),
                "slices_processed": total_processed,
                "slices_failed": total_failed,
                "events_matched": total_events,
                "entities_emitted": ent_total,
                "connections_emitted": conn_total,
                "sources_emitted": src_total,
            },
            status="success" if total_failed == 0 else "partial_failure",
        )
        return StreamCycleResult(
            filter_summary=resolved.summary(),
            sink_name=sink.name,
            slices_processed=total_processed,
            slices_failed=total_failed,
            backfill_slices_processed=backfill_slices,
            events_matched=total_events,
            entities_emitted=ent_total,
            connections_emitted=conn_total,
            sources_emitted=src_total,
            latest_watermark=latest_wm,
        )
    except Exception as exc:
        sync_state.record_run_outcome(job_key, success=False, error=str(exc))
        raise
    finally:
        await sink.aclose()
        if owns_gdelt:
            await gd.aclose()


async def run_watch_daemon(
    cfg: SeedConfig,
    store: ParquetStore,
    *,
    interval_minutes: float = 15.0,
    sink_specs: list[str] | None = None,
    include_wikidata_every: int = 24,
    compact_every: int = 24,
    prune_raw_days: float = 14.0,
    database_url: str | None = None,
    auto_load: bool = False,
    recompute_url: str | None = None,
    cluster_events_url: str | None = None,
    retry_policy: RetryPolicy | None = None,
    max_cycles: int | None = None,
) -> int:
    """Continuous resilient daemon with graceful shutdown, adaptive backoff & maintenance."""
    policy = retry_policy or RetryPolicy()
    stop_event = asyncio.Event()

    loop = asyncio.get_running_loop()
    for sig in (signal.SIGINT, signal.SIGTERM):
        try:
            loop.add_signal_handler(sig, stop_event.set)
        except NotImplementedError:
            pass

    cycle = 0
    consecutive_errors = 0
    base_sleep = max(1.0, interval_minutes * 60.0)

    while not stop_event.is_set():
        cycle += 1
        run_wd = include_wikidata_every > 0 and (
            cycle == 1 or cycle % include_wikidata_every == 0
        )
        try:
            res = await run_stream_cycle(
                cfg,
                store,
                sink_specs=sink_specs,
                include_wikidata=run_wd,
                auto_backfill=True,
                database_url=database_url,
                auto_load=auto_load,
                recompute_url=recompute_url,
                cluster_events_url=cluster_events_url,
                retry_policy=policy,
            )
            consecutive_errors = 0
            print(
                f"[watch cycle={cycle}] filter={res.filter_summary} sink={res.sink_name} "
                f"slices={res.slices_processed} (backfill={res.backfill_slices_processed}, "
                f"failed={res.slices_failed}) events={res.events_matched} "
                f"emitted=({res.entities_emitted}e/{res.connections_emitted}c/{res.sources_emitted}s) "
                f"wm={res.latest_watermark}",
                flush=True,
            )

            if compact_every > 0 and cycle % compact_every == 0:
                stats = store.compact()
                pruned = store.prune_raw_snapshots(max_age_days=prune_raw_days)
                print(
                    f"[watch maintenance] compacted {stats.files_before}->{stats.files_after} files, "
                    f"pruned {pruned} old raw snapshots",
                    flush=True,
                )
            sleep_sec = base_sleep
        except Exception as exc:  # noqa: BLE001
            consecutive_errors += 1
            backoff = policy.delay_for_attempt(consecutive_errors)
            sleep_sec = min(base_sleep, max(backoff, 5.0))
            print(
                f"[watch cycle={cycle}] ERROR ({consecutive_errors} consecutive): {exc}. "
                f"Retrying in {sleep_sec:.1f}s...",
                flush=True,
            )

        if max_cycles is not None and cycle >= max_cycles:
            break

        try:
            await asyncio.wait_for(stop_event.wait(), timeout=sleep_sec)
        except TimeoutError:
            continue

    return cycle
