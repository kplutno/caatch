"""CLI entrypoint for Caatch's scalable Polars/Parquet data ingestion pipeline."""

import argparse
import asyncio
import os
import sys
from pathlib import Path

import polars as pl

from caatch_ingestion.config import FetchConfig, SeedConfig
from caatch_ingestion.loader import load_parquet_to_database
from caatch_ingestion.pipeline import run_ingest, run_refresh, run_transform
from caatch_ingestion.schemas import ENTITY_TYPES
from caatch_ingestion.storage import ParquetStore

DEFAULT_CONFIG_PATH = (
    Path(__file__).resolve().parent.parent / "config" / "default_seed.yaml"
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
        help="Re-fetch all tracked entities regardless of revision ID.",
    )
    p_refresh.add_argument(
        "--no-wikipedia",
        action="store_true",
        help="Skip Wikipedia REST summary enrichment during refresh.",
    )

    # compact
    subparsers.add_parser(
        "compact",
        help="Lazily deduplicate partitions, prune tombstones, and compact Parquet files.",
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
        help="Rows per COPY/batch chunk (default: 5000).",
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

    if limit > 0:
        for et in ("event", "person"):
            df = ds.entities_of_type(et)
            if df.height > 0:
                print(f"\n=== Sample {et}s (top {min(limit, df.height)}) ===")
                print(
                    df.select(
                        "external_id",
                        "name",
                        "occurred_at",
                        pl.col("description").str.slice(0, 60).alias("description"),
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

    if args.command == "ingest":
        cfg = SeedConfig.from_yaml(args.config)
        if args.sparql:
            cfg.sparql_discovery.enabled = True
        if args.no_wikipedia:
            cfg.fetch.enrich_wikipedia = False
        if args.max_neighbors is not None:
            cfg.fetch.max_neighbor_entities = args.max_neighbors

        result = asyncio.run(run_ingest(cfg, store))
        print(f"Saved raw snapshot : {result.raw_snapshot_dir}")
        print(f"Fetched Wikidata   : {result.fetched_entity_count} entities")
        print(f"Fetched Wikipedia  : {result.wikipedia_summary_count} summaries")
        print(f"Processed entities : {result.dataset.entity_counts()}")
        print(f"Connections        : {result.dataset.connections.height}")
        print(f"Provenance links   : {result.dataset.sources.height}")
        print(f"Partition files    : {store.partition_file_counts()}")
        return 0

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
        refresh_result = asyncio.run(run_refresh(fetch_cfg, store, force=args.force))
        print(f"Checked tracked QIDs : {refresh_result.checked_count}")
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
        return 0

    if args.command == "load":
        load_stats = asyncio.run(
            load_parquet_to_database(
                store, args.database_url, batch_size=args.batch_size
            )
        )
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
