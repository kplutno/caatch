"""Sturdy continuous runner: streaming direct-to-sink, exponential backoff, watch daemon & backfill."""

import asyncio
import logging
import signal
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta

import httpx

from caatch_ingestion.config import SeedConfig
from caatch_ingestion.loader import load_parquet_to_database
from caatch_ingestion.pipeline import _known_entities_by_name, run_ingest
from caatch_ingestion.retry import RetryPolicy, retry_async
from caatch_ingestion.sinks import DataSink, SinkMetrics, build_sink
from caatch_ingestion.sources.gdelt import (
    GdeltClient,
    generate_slice_timestamps,
    generate_slice_timestamps_for_window,
)
from caatch_ingestion.state import SyncStateStore
from caatch_ingestion.storage import ParquetStore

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


async def trigger_score_recompute(
    recompute_url: str, *, retry_policy: RetryPolicy
) -> bool:
    """POST to backend `/api/system/recompute-scores` with exponential backoff."""
    async with httpx.AsyncClient(timeout=30.0) as client:

        async def _post() -> bool:
            resp = await client.post(recompute_url)
            resp.raise_for_status()
            return True

        try:
            return await retry_async(
                _post,
                policy=retry_policy,
                retry_on=(httpx.HTTPError, httpx.TimeoutException),
            )
        except (httpx.HTTPError, httpx.TimeoutException) as exc:
            logger.warning("Score recompute failed after retries: %s", exc)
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
    retry_policy: RetryPolicy | None = None,
    gdelt_client: GdeltClient | None = None,
    recompute_url: str | None = None,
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
        total_processed = 0
        total_failed = 0
        total_events = 0
        ent_total = 0
        conn_total = 0
        src_total = 0
        last_ts: str | None = sync_state.get_gdelt_watermark(gdelt_wm_key)

        if from_ts and to_ts:
            slices = generate_slice_timestamps_for_window(
                from_ts, to_ts, max_slices=max_slices
            )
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
    retry_policy: RetryPolicy | None = None,
    gdelt_client: GdeltClient | None = None,
) -> StreamCycleResult:
    """Execute one sturdy low-memory streaming ingestion cycle with auto-backfill."""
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

        if recompute_url and (ent_total > 0 or conn_total > 0):
            await trigger_score_recompute(recompute_url, retry_policy=policy)

        sync_state.record_run_outcome(
            job_key,
            success=total_failed == 0,
            error=f"{total_failed} slice(s) queued for backfill"
            if total_failed > 0
            else None,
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
