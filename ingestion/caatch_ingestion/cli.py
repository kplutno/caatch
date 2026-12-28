"""CLI entrypoint for Caatch's scalable Polars/Parquet data ingestion pipeline."""

import argparse
import asyncio
import os
import sys
from pathlib import Path

import polars as pl

from caatch_ingestion.config import FetchConfig, SeedConfig
from caatch_ingestion.geo import BUILTIN_SCOPES, COUNTRIES
from caatch_ingestion.loader import load_parquet_to_database
from caatch_ingestion.pipeline import run_ingest, run_refresh, run_transform
from caatch_ingestion.retry import RetryPolicy
from caatch_ingestion.runner import run_backfill, run_stream_cycle, run_watch_daemon
from caatch_ingestion.schemas import ENTITY_TYPES
from caatch_ingestion.storage import ParquetStore

DEFAULT_CONFIG_PATH = (
    Path(__file__).resolve().parent.parent / "config" / "eu_nato_us_europe.yaml"
)
DEFAULT_DATA_DIR = Path(__file__).resolve().parent.parent.parent / "data"


def _build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="caatch-ingest",
        description="Ingest, compact, refresh, and bulk-load historical political data.",
    )
    parser.add_argument(
        "--data-dir",
        type=Path,
        default=DEFAULT_DATA_DIR,
        help=f"Root directory for raw/processed/state storage (default: {DEFAULT_DATA_DIR})",
    )

    subparsers = parser.add_subparsers(dest="command", required=True)

    # ingest
    p_ingest = subparsers.add_parser(
        "ingest",
        help="Fetch seed + neighbor data from Wikidata/Wikipedia into partitioned Parquet.",
    )
    p_ingest.add_argument(
        "--config",
        type=Path,
        default=DEFAULT_CONFIG_PATH,
        help=f"Seed YAML config path (default: {DEFAULT_CONFIG_PATH})",
    )
    p_ingest.add_argument(
        "--sparql",
        action="store_true",
        help="Enable SPARQL event discovery in addition to curated seed QIDs.",
    )
    p_ingest.add_argument(
        "--no-wikipedia",
        action="store_true",
        help="Skip Wikipedia REST summary enrichment.",
    )
    p_ingest.add_argument(
        "--max-neighbors",
        type=int,
        default=None,
        help="Override max neighbor entities hydrated from Wikidata.",
    )
    p_ingest.add_argument(
        "--full",
        action="store_true",
        help="Re-fetch full seed & neighbors instead of skipping already-cataloged QIDs.",
    )
    p_ingest.add_argument(
        "--check-updates",
        action="store_true",
        help="Also run lightweight revision checks on already-cataloged seed QIDs.",
    )
    p_ingest.add_argument(
        "--scope",
        action="append",
        dest="scopes",
        default=None,
        help="Override/set geographic scope (repeatable, e.g. --scope EU --scope NATO --scope US --scope EUROPE or --scope WORLD).",
    )
    p_ingest.add_argument(
        "--country",
        action="append",
        dest="countries",
        default=None,
        help="Explicit ISO-2/ISO-3 country filter (repeatable, e.g. --country PL --country US).",
    )
    p_ingest.add_argument(
        "--exclude-country",
        action="append",
        dest="exclude_countries",
        default=None,
        help="Country code to exclude (repeatable).",
    )
    p_ingest.add_argument(
        "--region",
        action="append",
        dest="regions",
        default=None,
        help="Filter by state/province/voivodeship name substring (repeatable).",
    )
    p_ingest.add_argument(
        "--city",
        action="append",
        dest="cities",
        default=None,
        help="Filter by city name substring (repeatable).",
    )
    p_ingest.add_argument(
        "--since-year",
        type=int,
        default=None,
        help="Override filter start year (e.g. --since-year 2020).",
    )
    p_ingest.add_argument(
        "--until-year",
        type=int,
        default=None,
        help="Override filter end year (e.g. --until-year 2026).",
    )
    p_ingest.add_argument(
        "--gdelt",
        action="store_true",
        help="Enable GDELT 2.0 filtered live news ingestion.",
    )
    p_ingest.add_argument(
        "--no-gdelt",
        action="store_true",
        help="Disable GDELT 2.0 ingestion even if enabled in config.",
    )
    p_ingest.add_argument(
        "--gdelt-hours",
        type=float,
        default=None,
        help="Override GDELT 2.0 lookback window in hours (default from config).",
    )
    p_ingest.add_argument(
        "--gdelt-max-events",
        type=int,
        default=None,
        help="Override max GDELT events to ingest.",
    )
    p_ingest.add_argument(
        "--stream",
        action="store_true",
        help="Stream each micro-batch directly to --sink in constant O(slice) memory with retries and auto-backfill.",
    )
    p_ingest.add_argument(
        "--sink",
        action="append",
        dest="sinks",
        default=None,
        help="Streaming destination URI (repeatable): 'parquet', 'jsonl://-', 'jsonl:///path', 'https://...', or a database URL.",
    )
    p_ingest.add_argument(
        "--auto-load",
        action="store_true",
        help="With --stream, also stream micro-batches directly into --database-url.",
    )
    p_ingest.add_argument(
        "--database-url",
        type=str,
        default=os.getenv(
            "DATABASE_URL", "cockroachdb+asyncpg://root@localhost:26257/caatch"
        ),
        help="Target database URL when --auto-load is enabled.",
    )
    p_ingest.add_argument(
        "--recompute-url",
        type=str,
        default=os.getenv("RECOMPUTE_SCORES_URL"),
        help="Optional backend URL (e.g. http://caatch-backend:8000/api/system/recompute-scores) called after ingest.",
    )
    p_ingest.add_argument(
        "--include-wikidata",
        action="store_true",
        help="When using --stream, also run incremental Wikidata discovery.",
    )
    p_ingest.add_argument(
        "--max-retries",
        type=int,
        default=5,
        help="Exponential backoff max retry attempts (default: 5).",
    )
    p_ingest.add_argument(
        "--backoff-base",
        type=float,
        default=1.0,
        help="Initial exponential backoff delay in seconds (default: 1.0).",
    )
    p_ingest.add_argument(
        "--backoff-max",
        type=float,
        default=60.0,
        help="Maximum exponential backoff delay in seconds (default: 60.0).",
    )

    # watch (continuous resilient daemon)
    p_watch = subparsers.add_parser(
        "watch",
        help="Run continuous low-memory streaming ingestion daemon with backoff, auto-backfill, and periodic compaction.",
    )
    p_watch.add_argument("--config", type=Path, default=DEFAULT_CONFIG_PATH)
    p_watch.add_argument("--scope", action="append", dest="scopes", default=None)
    p_watch.add_argument("--country", action="append", dest="countries", default=None)
    p_watch.add_argument("--interval-minutes", type=float, default=15.0)
    p_watch.add_argument(
        "--sink",
        action="append",
        dest="sinks",
        default=None,
        help="Destination sink URI (repeatable): parquet, jsonl://-, https://..., or DB URL.",
    )
    p_watch.add_argument("--auto-load", action="store_true")
    p_watch.add_argument(
        "--database-url",
        type=str,
        default=os.getenv(
            "DATABASE_URL", "cockroachdb+asyncpg://root@localhost:26257/caatch"
        ),
    )
    p_watch.add_argument(
        "--recompute-url",
        type=str,
        default=os.getenv("RECOMPUTE_SCORES_URL"),
    )
    p_watch.add_argument("--wikidata-every", type=int, default=24)
    p_watch.add_argument("--compact-every", type=int, default=24)
    p_watch.add_argument("--prune-raw-days", type=float, default=14.0)
    p_watch.add_argument("--max-retries", type=int, default=5)
    p_watch.add_argument("--backoff-base", type=float, default=1.0)
    p_watch.add_argument("--backoff-max", type=float, default=60.0)
    p_watch.add_argument("--max-cycles", type=int, default=None)

    # backfill (automatic failed-window drain or explicit historical range)
    p_backfill = subparsers.add_parser(
        "backfill",
        help="Backfill failed/missed ingestion windows or an explicit GDELT time window.",
    )
    p_backfill.add_argument("--config", type=Path, default=DEFAULT_CONFIG_PATH)
    p_backfill.add_argument("--scope", action="append", dest="scopes", default=None)
    p_backfill.add_argument(
        "--country", action="append", dest="countries", default=None
    )
    p_backfill.add_argument(
        "--from-ts",
        type=str,
        default=None,
        help="Start timestamp (YYYYMMDDHHMMSS UTC). Omit with --to-ts to auto-drain pending failed/missed windows.",
    )
    p_backfill.add_argument(
        "--to-ts",
        type=str,
        default=None,
        help="End timestamp (YYYYMMDDHHMMSS UTC).",
    )
    p_backfill.add_argument(
        "--max-slices",
        type=int,
        default=48,
        help="Max 15-min slices processed per backfill run (default: 48 = 12 hours).",
    )
    p_backfill.add_argument("--sink", action="append", dest="sinks", default=None)
    p_backfill.add_argument("--auto-load", action="store_true")
    p_backfill.add_argument(
        "--database-url",
        type=str,
        default=os.getenv(
            "DATABASE_URL", "cockroachdb+asyncpg://root@localhost:26257/caatch"
        ),
    )
    p_backfill.add_argument(
        "--recompute-url",
        type=str,
        default=os.getenv("RECOMPUTE_SCORES_URL"),
    )
    p_backfill.add_argument("--max-retries", type=int, default=5)
    p_backfill.add_argument("--backoff-base", type=float, default=1.0)
    p_backfill.add_argument("--backoff-max", type=float, default=60.0)

    # scopes
    subparsers.add_parser(
        "scopes",
        help="List all built-in global scopes and country coverage.",
    )

    # transform
    p_transform = subparsers.add_parser(
        "transform",
        help="Re-run Polars normalization offline from a saved raw snapshot.",
    )
    p_transform.add_argument(
        "--run-dir",
        type=Path,
        default=None,
        help="Specific raw snapshot directory (defaults to latest).",
    )
    p_transform.add_argument(
        "--overwrite",
        action="store_true",
        help="Replace all processed Parquet partitions instead of appending.",
    )

    # refresh
    p_refresh = subparsers.add_parser(
        "refresh",
        help="Incrementally check catalog revisions on Wikidata and append stale deltas.",
    )
    p_refresh.add_argument(
        "--config",
        type=Path,
        default=DEFAULT_CONFIG_PATH,
        help="Config YAML path for fetch settings (User-Agent, rate limit, Wikipedia).",
    )
    p_refresh.add_argument(
        "--force",
        action="store_true",
        help="Re-fetch all tracked entities regardless of revision ID or TTL.",
    )
    p_refresh.add_argument(
        "--stale-after-days",
        type=float,
        default=None,
        help="Only check entities last fetched more than N days ago.",
    )
    p_refresh.add_argument(
        "--no-wikipedia",
        action="store_true",
        help="Skip Wikipedia REST summary enrichment during refresh.",
    )

    # compact
    p_compact = subparsers.add_parser(
        "compact",
        help="Lazily deduplicate partitions, prune tombstones, and compact Parquet files.",
    )
    p_compact.add_argument(
        "--prune-raw-days",
        type=float,
        default=None,
        help="Optionally delete raw snapshot directories older than N days.",
    )

    # load
    p_load = subparsers.add_parser(
        "load",
        help="Bulk-load deduplicated Parquet tables into CockroachDB/PostgreSQL or SQLite.",
    )
    p_load.add_argument(
        "--database-url",
        type=str,
        default=os.getenv(
            "DATABASE_URL", "cockroachdb+asyncpg://root@localhost:26257/caatch"
        ),
        help="Target database URL (defaults to $DATABASE_URL).",
    )
    p_load.add_argument(
        "--batch-size",
        type=int,
        default=5000,
        help="Rows per UNNEST/batch chunk (default: 5000).",
    )
    p_load.add_argument(
        "--clear",
        action="store_true",
        help="Delete existing rows in entity, connection, and source_reference before loading.",
    )
    p_load.add_argument(
        "--full",
        action="store_true",
        help="Ignore incremental DB load watermark and upsert all Parquet rows.",
    )

    # inspect
    p_inspect = subparsers.add_parser(
        "inspect",
        help="Lazily inspect row counts, partition counts, and sample Parquet rows.",
    )
    p_inspect.add_argument(
        "--limit",
        type=int,
        default=5,
        help="Number of sample rows to display per table (default: 5).",
    )

    return parser


def _print_inspect(store: ParquetStore, limit: int) -> None:
    ds = store.read_dataset()
    counts = ds.entity_counts()
    part_counts = store.partition_file_counts()

    print(f"Data directory: {store.data_dir}")
    print(f"Partition files: {part_counts}")
    print("\n=== Processed Parquet Summary (Lazy Deduplicated) ===")
    for et in ENTITY_TYPES:
        print(f"  {et:14s}: {counts[et]:>6d} rows")
    print(f"  {'connections':14s}: {ds.connections.height:>6d} rows")
    print(f"  {'sources':14s}: {ds.sources.height:>6d} rows")
    print(f"  {'catalog':14s}: {ds.catalog.height:>6d} rows")

    if ds.connections.height > 0:
        print("\n=== Connections by Label ===")
        print(ds.connections.group_by("label").len().sort("len", descending=True))

    if ds.sources.height > 0:
        print("\n=== Provenance Links by Source & Target Type ===")
        print(
            ds.sources.group_by(["source_name", "target_type"])
            .len()
            .sort(["source_name", "target_type"])
        )

    if ds.entities.height > 0 and "country_code" in ds.entities.columns:
        geo_counts = (
            ds.entities.filter(pl.col("country_code").is_not_null())
            .group_by(["country_code", "country_name"])
            .len()
            .sort("len", descending=True)
            .head(15)
        )
        if geo_counts.height > 0:
            print("\n=== Top Countries ===")
            print(geo_counts)

    if limit > 0:
        for et in ("event", "person"):
            df = ds.entities_of_type(et)
            if df.height > 0:
                print(f"\n=== Sample {et}s (top {min(limit, df.height)}) ===")
                print(
                    df.select(
                        "external_id",
                        "name",
                        "country_code",
                        "city",
                        "occurred_at",
                        pl.col("description").str.slice(0, 50).alias("description"),
                    ).head(limit)
                )

        if ds.sources.height > 0:
            print(
                f"\n=== Sample Provenance Links (top {min(limit, ds.sources.height)}) ==="
            )
            print(
                ds.sources.select(
                    "target_type", "source_name", "url", "revision_id"
                ).head(limit)
            )


def main(argv: list[str] | None = None) -> int:
    parser = _build_parser()
    args = parser.parse_args(argv)
    store = ParquetStore(args.data_dir)

    if args.command == "scopes":
        print(f"World registry: {len(COUNTRIES)} countries\n")
        print(f"{'SCOPE':16s} {'COUNTRIES':>9s}  SAMPLE")
        print("-" * 64)
        print(f"{'WORLD':16s} {len(COUNTRIES):>9d}  All countries (unrestricted)")
        for scope_name in sorted(BUILTIN_SCOPES.keys()):
            codes = BUILTIN_SCOPES[scope_name]
            sample = ", ".join(codes[:10]) + ("..." if len(codes) > 10 else "")
            print(f"{scope_name:16s} {len(codes):>9d}  {sample}")
        return 0

    if args.command == "ingest":
        cfg = SeedConfig.from_yaml(args.config)
        if args.sparql:
            cfg.sparql_discovery.enabled = True
        if args.no_wikipedia:
            cfg.fetch.enrich_wikipedia = False
        if args.max_neighbors is not None:
            cfg.fetch.max_neighbor_entities = args.max_neighbors
        if args.scopes is not None:
            cfg.filter.scopes = args.scopes
        if args.countries is not None:
            cfg.filter.countries = args.countries
        if args.exclude_countries is not None:
            cfg.filter.exclude_countries = args.exclude_countries
        if args.regions is not None:
            cfg.filter.regions = args.regions
        if args.cities is not None:
            cfg.filter.cities = args.cities
        if args.since_year is not None:
            cfg.filter.start_year = args.since_year
        if args.until_year is not None:
            cfg.filter.end_year = args.until_year
        if args.gdelt:
            cfg.gdelt.enabled = True
        if args.no_gdelt:
            cfg.gdelt.enabled = False
        if args.gdelt_hours is not None:
            cfg.gdelt.lookback_hours = args.gdelt_hours
        if args.gdelt_max_events is not None:
            cfg.gdelt.max_events = args.gdelt_max_events

        if args.stream:
            policy = RetryPolicy(
                max_attempts=args.max_retries,
                base_delay_seconds=args.backoff_base,
                max_delay_seconds=args.backoff_max,
            )
            stream_res = asyncio.run(
                run_stream_cycle(
                    cfg,
                    store,
                    sink_specs=args.sinks,
                    include_wikidata=args.include_wikidata,
                    auto_backfill=True,
                    database_url=args.database_url,
                    auto_load=args.auto_load,
                    recompute_url=args.recompute_url,
                    retry_policy=policy,
                )
            )
            print(f"Active filter      : {stream_res.filter_summary}")
            print(f"Stream sink        : {stream_res.sink_name}")
            print(
                f"Slices processed   : {stream_res.slices_processed} "
                f"(backfill={stream_res.backfill_slices_processed}, failed={stream_res.slices_failed})"
            )
            print(f"Matched events     : {stream_res.events_matched}")
            print(
                f"Emitted rows       : entities={stream_res.entities_emitted}, "
                f"connections={stream_res.connections_emitted}, sources={stream_res.sources_emitted}"
            )
            print(f"Latest watermark   : {stream_res.latest_watermark}")
            return 0 if stream_res.slices_failed == 0 else 2

        result = asyncio.run(
            run_ingest(
                cfg,
                store,
                incremental=not args.full,
                check_updates=args.check_updates,
            )
        )
        print(f"Active filter      : {result.filter_summary}")
        if result.raw_snapshot_dir:
            print(f"Saved raw snapshot : {result.raw_snapshot_dir}")
        print(f"Fetched Wikidata   : {result.fetched_entity_count} entities")
        print(f"Skipped cached     : {result.skipped_cached_count} seeds")
        print(f"Fetched Wikipedia  : {result.wikipedia_summary_count} summaries")
        if cfg.gdelt.enabled:
            print(
                f"GDELT 2.0 live     : {result.gdelt_events_count} events "
                f"({result.gdelt_slices_fetched} slices)"
            )
        print(f"Processed entities : {result.dataset.entity_counts()}")
        print(f"Connections        : {result.dataset.connections.height}")
        print(f"Provenance links   : {result.dataset.sources.height}")
        print(f"Partition files    : {store.partition_file_counts()}")
        return 0

    if args.command == "watch":
        cfg = SeedConfig.from_yaml(args.config)
        if args.scopes is not None:
            cfg.filter.scopes = args.scopes
        if args.countries is not None:
            cfg.filter.countries = args.countries
        policy = RetryPolicy(
            max_attempts=args.max_retries,
            base_delay_seconds=args.backoff_base,
            max_delay_seconds=args.backoff_max,
        )
        cycles = asyncio.run(
            run_watch_daemon(
                cfg,
                store,
                interval_minutes=args.interval_minutes,
                sink_specs=args.sinks,
                include_wikidata_every=args.wikidata_every,
                compact_every=args.compact_every,
                prune_raw_days=args.prune_raw_days,
                database_url=args.database_url,
                auto_load=args.auto_load,
                recompute_url=args.recompute_url,
                retry_policy=policy,
                max_cycles=args.max_cycles,
            )
        )
        print(f"Watch daemon stopped cleanly after {cycles} cycle(s).")
        return 0

    if args.command == "backfill":
        cfg = SeedConfig.from_yaml(args.config)
        if args.scopes is not None:
            cfg.filter.scopes = args.scopes
        if args.countries is not None:
            cfg.filter.countries = args.countries
        sinks = list(args.sinks or ["parquet"])
        if args.auto_load and args.database_url and args.database_url not in sinks:
            sinks.append(args.database_url)
        policy = RetryPolicy(
            max_attempts=args.max_retries,
            base_delay_seconds=args.backoff_base,
            max_delay_seconds=args.backoff_max,
        )
        bf_res = asyncio.run(
            run_backfill(
                cfg,
                store,
                sink_specs=sinks,
                from_ts=args.from_ts,
                to_ts=args.to_ts,
                max_slices=args.max_slices,
                retry_policy=policy,
                recompute_url=args.recompute_url,
            )
        )
        print(f"Backfill filter    : {bf_res.filter_summary}")
        print(f"Backfill sink      : {bf_res.sink_name}")
        print(
            f"Backfill slices    : {bf_res.slices_processed} ok, {bf_res.slices_failed} failed"
        )
        print(f"Matched events     : {bf_res.events_matched}")
        print(
            f"Emitted rows       : entities={bf_res.entities_emitted}, "
            f"connections={bf_res.connections_emitted}, sources={bf_res.sources_emitted}"
        )
        print(f"Latest watermark   : {bf_res.latest_watermark}")
        return 0 if bf_res.slices_failed == 0 else 2

    if args.command == "transform":
        dataset = run_transform(store, run_dir=args.run_dir, overwrite=args.overwrite)
        print(f"Transformed entities : {dataset.entity_counts()}")
        print(f"Connections          : {dataset.connections.height}")
        print(f"Provenance links     : {dataset.sources.height}")
        return 0

    if args.command == "refresh":
        fetch_cfg = (
            SeedConfig.from_yaml(args.config).fetch
            if args.config.exists()
            else FetchConfig()
        )
        if args.no_wikipedia:
            fetch_cfg.enrich_wikipedia = False
        refresh_result = asyncio.run(
            run_refresh(
                fetch_cfg,
                store,
                stale_after_days=args.stale_after_days,
                force=args.force,
            )
        )
        print(f"Checked tracked QIDs : {refresh_result.checked_count}")
        print(f"Skipped fresh (TTL)  : {refresh_result.skipped_fresh_count}")
        print(f"Changed/stale QIDs   : {refresh_result.changed_count}")
        print(f"Missing/deleted QIDs : {refresh_result.missing_count}")
        if refresh_result.raw_snapshot_dir:
            print(f"Refresh snapshot     : {refresh_result.raw_snapshot_dir}")
        print(f"Total entities       : {refresh_result.dataset.entity_counts()}")
        print(f"Total connections    : {refresh_result.dataset.connections.height}")
        print(f"Total sources        : {refresh_result.dataset.sources.height}")
        return 0

    if args.command == "compact":
        stats = store.compact()
        print(f"Compacted files  : {stats.files_before} -> {stats.files_after}")
        print(f"Entities         : {stats.entity_rows}")
        print(f"Connections      : {stats.connection_rows}")
        print(f"Sources          : {stats.source_rows}")
        if args.prune_raw_days is not None:
            pruned = store.prune_raw_snapshots(max_age_days=args.prune_raw_days)
            print(f"Pruned raw snaps : {pruned}")
        return 0

    if args.command == "load":
        load_stats = asyncio.run(
            load_parquet_to_database(
                store,
                args.database_url,
                batch_size=args.batch_size,
                incremental=not args.full,
                clear=args.clear,
            )
        )
        mode = "incremental" if load_stats.incremental else "full"
        print(f"Load mode          : {mode}")
        print(f"Loaded entities    : {load_stats.entities_loaded}")
        print(f"Loaded connections : {load_stats.connections_loaded}")
        print(f"Loaded sources     : {load_stats.sources_loaded}")
        return 0

    if args.command == "inspect":
        _print_inspect(store, args.limit)
        return 0

    parser.print_help()
    return 1


if __name__ == "__main__":
    sys.exit(main())
