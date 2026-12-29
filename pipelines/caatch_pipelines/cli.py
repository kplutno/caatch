"""CLI entrypoint for Caatch's scalable Polars/Parquet data ingestion pipeline."""

import argparse
import asyncio
import json
import os
import signal
import sys
import traceback
import uuid
from contextlib import suppress
from pathlib import Path
from typing import Any

import asyncpg
import polars as pl

from caatch_pipelines.config import FetchConfig, SeedConfig
from caatch_pipelines.db_models import (
    create_pipeline_engine,
    create_pipeline_session_factory,
)
from caatch_pipelines.disk_pipelines import (
    VALID_TARGETS,
    materialize_processed_to_snapshot,
    resolve_storage_target,
    run_compute_similarities_on_disk,
    run_deduplicate_on_disk,
    run_enrich_descriptions_on_disk,
    run_precompute_on_disk,
    run_promote_publications_on_disk,
    run_quality_check_on_disk,
    run_refresh_weights_on_disk,
)
from caatch_pipelines.duplicate_candidates import discover_duplicate_people_sql
from caatch_pipelines.extraction import (
    ArticleLinkExtractor,
    ExtractionConfig,
    LLMProviderConfig,
    evaluate_extractor,
    export_jsonl_dataset,
    generate_extraction_dataset,
    list_llm_providers,
)
from caatch_pipelines.geo import BUILTIN_SCOPES, COUNTRIES
from caatch_pipelines.loader import load_parquet_to_database
from caatch_pipelines.logging_utils import (
    configure_pipeline_logging,
    emit_pipeline_run_log,
    pipeline_log_context,
    pipeline_logger,
    shutdown_pipeline_logging,
)
from caatch_pipelines.orchestrator import (
    BATCH_STAGES,
    CONSOLIDATED_PIPELINES,
    run_batch_stage,
    run_graph_maintenance_pipeline,
    run_live_sync_pipeline,
    run_projections_pipeline,
    run_quality_backup_pipeline,
)
from caatch_pipelines.parent_events import (
    normalize_existing_storyline_titles_sql,
    prune_empty_storylines_on_conn,
    regenerate_storyline_titles_llm_sql,
)
from caatch_pipelines.pipeline import (
    _known_entities_by_name,
    run_ingest,
    run_refresh,
    run_transform,
)
from caatch_pipelines.precompute import (
    precompute_admin_overview_projection,
    precompute_person_feed_projections,
    precompute_person_feed_scope_rankings,
    run_ingestion_precompute,
)
from caatch_pipelines.reference_data import sync_reference_data_for_url
from caatch_pipelines.retry import RetryPolicy
from caatch_pipelines.runner import (
    run_backfill,
    run_stream_cycle,
    run_watch_daemon,
)
from caatch_pipelines.schemas import ENTITY_TYPES
from caatch_pipelines.snapshot import (
    SUPPORTED_DISK_FORMATS,
    diff_snapshots,
    export_db_snapshot,
    list_snapshots,
    prune_snapshots,
    restore_db_snapshot,
    verify_snapshot,
)
from caatch_pipelines.sources.poland_history import (
    ALL_HISTORY_SOURCES,
    run_poland_history_backfill,
)
from caatch_pipelines.sources.wiki_current_events import WikiCurrentEventsClient
from caatch_pipelines.storage import ParquetStore
from caatch_pipelines.storyline_llm import (
    StorylineLLMConfig,
    list_storyline_llm_providers,
)

DEFAULT_CONFIG_PATH = (
    Path(__file__).resolve().parent.parent / "config" / "eu_nato_us_europe.yaml"
)
DEFAULT_DATA_DIR = Path(__file__).resolve().parent.parent.parent / "data"


def _add_storage_target_args(
    subparser: argparse.ArgumentParser,
    *,
    default_target: str = "cockroach",
    include_database_url: bool = True,
) -> None:
    """Add unified dual-target (`cockroach` | `parquet` | `jsonl` | `disk` | `both`) flags."""
    subparser.add_argument(
        "--target",
        type=str,
        choices=list(VALID_TARGETS),
        default=default_target,
        help=(
            "Storage target: 'cockroach' (DB only), 'parquet'/'jsonl'/'disk' (offline disk snapshot only), "
            f"or 'both' (run on CockroachDB + save versioned disk snapshot). Default: {default_target}."
        ),
    )
    subparser.add_argument(
        "--format",
        dest="disk_format",
        type=str,
        choices=list(SUPPORTED_DISK_FORMATS),
        default="parquet",
        help="Disk snapshot format when saving to disk ('parquet' or 'jsonl', default: parquet).",
    )
    subparser.add_argument(
        "--snapshot-version",
        type=str,
        default="latest",
        help="Input disk snapshot version when --target is disk/parquet/jsonl (default: latest).",
    )
    subparser.add_argument(
        "--output-version",
        type=str,
        default=None,
        help="Explicit output snapshot version tag when saving to disk (default: UTC timestamp).",
    )
    if include_database_url:
        subparser.add_argument(
            "--database-url",
            type=str,
            default=os.getenv(
                "DATABASE_URL", "cockroachdb+asyncpg://root@localhost:26257/caatch"
            ),
            help="Target CockroachDB/PostgreSQL/SQLite URL (defaults to $DATABASE_URL).",
        )


def _build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="caatch-pipelines",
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
    _add_storage_target_args(
        p_ingest, default_target="parquet", include_database_url=True
    )
    p_ingest.add_argument(
        "--save-snapshot",
        action="store_true",
        help="After ingest finishes, also materialize a checksummed versioned disk snapshot under <data-dir>/snapshots/.",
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
    _add_storage_target_args(
        p_watch, default_target="parquet", include_database_url=True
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
        help="Max GDELT slices processed per backfill run (default: 48).",
    )
    p_backfill.add_argument(
        "--step-hours",
        type=float,
        default=0.25,
        help="Hours between sampled GDELT slices (0.25=15min, 12=twice daily, 24=daily).",
    )
    p_backfill.add_argument(
        "--concurrency",
        type=int,
        default=1,
        help="Concurrent slice downloads during explicit range backfill (default: 1).",
    )
    p_backfill.add_argument(
        "--no-wikipedia",
        action="store_true",
        help="Skip inline Wikipedia bio lookups during large historical GDELT backfills.",
    )
    p_backfill.add_argument(
        "--gdelt-max-events",
        type=int,
        default=None,
        help="Override max GDELT events kept per slice.",
    )
    p_backfill.add_argument(
        "--gdelt-min-mentions",
        type=int,
        default=None,
        help="Override min GDELT news mentions per event.",
    )
    p_backfill.add_argument("--sink", action="append", dest="sinks", default=None)
    p_backfill.add_argument("--auto-load", action="store_true")
    _add_storage_target_args(
        p_backfill, default_target="parquet", include_database_url=True
    )
    p_backfill.add_argument("--max-retries", type=int, default=5)
    p_backfill.add_argument("--backoff-base", type=float, default=1.0)
    p_backfill.add_argument("--backoff-max", type=float, default=60.0)

    # wiki-events (Wikipedia Current Events Portal multi-month/1-year curated backfill)
    p_wiki_ev = subparsers.add_parser(
        "wiki-events",
        help="Ingest curated daily geopolitical/world events from Wikipedia Current Events Portal.",
    )
    p_wiki_ev.add_argument("--config", type=Path, default=DEFAULT_CONFIG_PATH)
    p_wiki_ev.add_argument(
        "--days",
        type=int,
        default=365,
        help="Number of past days to ingest (default: 365 = full year).",
    )
    p_wiki_ev.add_argument("--scope", action="append", dest="scopes", default=None)

    # extraction-dataset (reproducible seeded JSONL dataset generation)
    p_ext_ds = subparsers.add_parser(
        "extraction-dataset",
        help="Generate reproducible seeded JSONL train/eval splits + SHA-256 manifest for extraction models.",
    )
    p_ext_ds.add_argument(
        "--output-dir",
        type=Path,
        default=DEFAULT_DATA_DIR / "extraction_dataset",
    )
    p_ext_ds.add_argument("--seed", type=int, default=42)
    p_ext_ds.add_argument("--num-examples", type=int, default=40)
    p_ext_ds.add_argument("--version", type=str, default="v1")

    # extraction-benchmark (evaluate any exchangeable LLM provider reproducibly)
    p_ext_bench = subparsers.add_parser(
        "extraction-benchmark",
        help="Benchmark any exchangeable article extraction provider on the reproducible eval split.",
    )
    p_ext_bench.add_argument(
        "--provider",
        type=str,
        default="none",
        help=f"Provider name ({', '.join(list_llm_providers())}).",
    )
    p_ext_bench.add_argument("--model", type=str, default="gemini-2.5-flash-lite")
    p_ext_bench.add_argument("--api-base", type=str, default=None)
    p_ext_bench.add_argument("--seed", type=int, default=42)
    p_ext_bench.add_argument("--num-examples", type=int, default=20)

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

    # refresh-weights (batched link weight calculation pipeline trigger with backoff)
    p_weights = subparsers.add_parser(
        "refresh-weights",
        help="Trigger the batched link weight calculation pipeline with exponential backoff retries.",
    )
    p_weights.add_argument(
        "--url",
        type=str,
        default=os.getenv(
            "WEIGHT_REFRESH_URL", "http://localhost:8000/api/system/refresh-weights"
        ),
        help="Backend link weight pipeline endpoint URL.",
    )
    p_weights.add_argument(
        "--stale-after-hours",
        type=float,
        default=None,
        help="Only refresh links older than N hours (omit for full refresh).",
    )
    p_weights.add_argument("--batch-size", type=int, default=5000)
    p_weights.add_argument("--max-retries", type=int, default=5)
    p_weights.add_argument("--backoff-base", type=float, default=2.0)
    p_weights.add_argument("--backoff-max", type=float, default=60.0)
    _add_storage_target_args(p_weights, default_target="cockroach")

    # deduplicate (smart context-aware entity deduplication pipeline trigger)
    p_dedup = subparsers.add_parser(
        "deduplicate",
        help="Trigger the smart context-aware entity deduplication pipeline with backoff retries.",
    )
    p_dedup.add_argument(
        "--url",
        type=str,
        default=os.getenv("DEDUP_URL", "http://localhost:8000/api/system/deduplicate"),
    )
    p_dedup.add_argument("--entity-type", type=str, default=None)
    p_dedup.add_argument("--min-similarity", type=float, default=0.84)
    p_dedup.add_argument("--dry-run", action="store_true")
    p_dedup.add_argument("--max-merges", type=int, default=500)
    p_dedup.add_argument("--max-retries", type=int, default=5)
    p_dedup.add_argument("--backoff-base", type=float, default=2.0)
    p_dedup.add_argument("--backoff-max", type=float, default=60.0)
    _add_storage_target_args(p_dedup, default_target="cockroach")

    # compute-similarities (hybrid 128-dim people vector & Top-K similarity pipeline)
    p_sim = subparsers.add_parser(
        "compute-similarities",
        help="Trigger the hybrid people vector & Top-K similarity pipeline with backoff retries.",
    )
    p_sim.add_argument(
        "--url",
        type=str,
        default=os.getenv(
            "SIMILARITY_URL", "http://localhost:8000/api/system/compute-similarities"
        ),
    )
    p_sim.add_argument("--top-k", type=int, default=15)
    p_sim.add_argument("--min-score", type=float, default=0.10)
    p_sim.add_argument("--max-retries", type=int, default=5)
    p_sim.add_argument("--backoff-base", type=float, default=2.0)
    p_sim.add_argument("--backoff-max", type=float, default=60.0)
    _add_storage_target_args(p_sim, default_target="cockroach")

    # enrich-descriptions (Wikipedia bio enrichment pipeline for missing/placeholder bios)
    p_enrich = subparsers.add_parser(
        "enrich-descriptions",
        help="Trigger the Wikipedia bio enrichment pipeline to replace missing/placeholder descriptions.",
    )
    p_enrich.add_argument(
        "--url",
        type=str,
        default=os.getenv(
            "ENRICH_URL", "http://localhost:8000/api/system/enrich-descriptions"
        ),
    )
    p_enrich.add_argument("--entity-type", type=str, default=None)
    p_enrich.add_argument("--limit", type=int, default=400)
    p_enrich.add_argument("--keep-placeholders", action="store_true")
    p_enrich.add_argument("--max-retries", type=int, default=5)
    p_enrich.add_argument("--backoff-base", type=float, default=2.0)
    p_enrich.add_argument("--backoff-max", type=float, default=60.0)
    _add_storage_target_args(p_enrich, default_target="cockroach")

    # promote-publications (promote news sources into Publication entities + MENTIONS links)
    p_pub = subparsers.add_parser(
        "promote-publications",
        help="Trigger promotion of existing news source references into Publication entities + MENTIONS.",
    )
    p_pub.add_argument(
        "--url",
        type=str,
        default=os.getenv(
            "PROMOTE_PUBS_URL", "http://localhost:8000/api/system/promote-publications"
        ),
    )
    p_pub.add_argument("--limit", type=int, default=5000)
    p_pub.add_argument("--max-retries", type=int, default=5)
    p_pub.add_argument("--backoff-base", type=float, default=2.0)
    p_pub.add_argument("--backoff-max", type=float, default=60.0)
    _add_storage_target_args(p_pub, default_target="cockroach")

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

    # quality-check (12-check automated data quality & golden-link evaluation)
    p_qc = subparsers.add_parser(
        "quality-check",
        help="Trigger the 12-check backend data quality & golden-link verification pipeline.",
    )
    p_qc.add_argument(
        "--url",
        type=str,
        default=os.getenv(
            "QUALITY_CHECK_URL",
            "http://localhost:8000/api/system/quality-check",
        ),
        help="Backend quality-check endpoint URL.",
    )
    p_qc.add_argument(
        "--min-score",
        type=float,
        default=75.0,
        help="Minimum passing composite quality score (0-100, default: 75.0).",
    )
    p_qc.add_argument(
        "--fail-on-error",
        action="store_true",
        help="Exit non-zero (code 2) if overall_status == 'fail' or score < --min-score.",
    )
    p_qc.add_argument("--max-retries", type=int, default=5)
    p_qc.add_argument("--backoff-base", type=float, default=1.0)
    p_qc.add_argument("--backoff-max", type=float, default=60.0)
    _add_storage_target_args(p_qc, default_target="cockroach")

    # precompute (offline/nearline embeddings, event clustering, article grouping & feed projections)
    p_pc = subparsers.add_parser(
        "precompute",
        help="Run offline/nearline embeddings, event clustering, article grouping, and feed projections (CockroachDB, disk Parquet/JSONL, or both).",
    )
    _add_storage_target_args(p_pc, default_target="cockroach")
    p_pc.add_argument("--lookback-hours", type=float, default=72.0)
    p_pc.add_argument("--max-publications", type=int, default=1000)
    p_pc.add_argument("--limit-event-projections", type=int, default=2000)
    p_pc.add_argument("--limit-person-projections", type=int, default=3000)
    p_pc.add_argument("--min-parent-subevents", type=int, default=3)
    p_pc.add_argument("--max-people-storylines", type=int, default=600)
    p_pc.add_argument(
        "--rebuild-storylines",
        action="store_true",
        help="Reset non-manual synthetic Storylines before materializing fresh ones.",
    )
    p_pc.add_argument(
        "--storyline-llm-provider",
        type=str,
        default=None,
        help=f"Optional Storyline headline/summary LLM provider ({', '.join(list_storyline_llm_providers())}). Defaults to env or 'heuristic'.",
    )
    p_pc.add_argument(
        "--storyline-llm-model",
        type=str,
        default=None,
        help="Model name for the Storyline LLM provider (e.g. 'qwen2.5:0.5b', 'qwen2.5:1.5b', 'gemini-2.5-flash-lite').",
    )
    p_pc.add_argument(
        "--storyline-llm-api-base",
        type=str,
        default=None,
        help="Optional API base URL for Ollama / OpenAI-compatible / llama-server.",
    )
    p_pc.add_argument(
        "--storyline-llm-max-calls",
        type=int,
        default=None,
        help="Maximum LLM calls per precompute run (budget guard).",
    )
    p_pc.add_argument(
        "--dirty-only",
        action="store_true",
        help="Only drain dirty_work_queue (fast 2-min worker mode; skips unembedded/backfill scans).",
    )

    # snapshot (versioned full-database disk export/restore/verify/diff/prune)
    p_snap = subparsers.add_parser(
        "snapshot",
        help="Export, restore, list, verify, diff, or prune checksummed versioned database snapshots on disk.",
    )
    snap_sub = p_snap.add_subparsers(dest="snapshot_action", required=True)

    p_snap_exp = snap_sub.add_parser(
        "export",
        help="Export full database tables into a versioned checksummed Parquet/JSONL snapshot on disk.",
    )
    p_snap_exp.add_argument(
        "--database-url",
        type=str,
        default=os.getenv(
            "DATABASE_URL", "cockroachdb+asyncpg://root@localhost:26257/caatch"
        ),
    )
    p_snap_exp.add_argument("--version", type=str, default=None)
    p_snap_exp.add_argument(
        "--format",
        dest="disk_format",
        type=str,
        choices=list(SUPPORTED_DISK_FORMATS),
        default="parquet",
    )
    p_snap_exp.add_argument("--include-users", action="store_true")
    p_snap_exp.add_argument("--notes", type=str, default=None)
    p_snap_exp.add_argument(
        "--prune-keep",
        type=int,
        default=None,
        help="Optionally prune older snapshots after export, keeping the newest N versions.",
    )

    p_snap_res = snap_sub.add_parser(
        "restore",
        help="Reproduce the full database cleanly from any versioned disk snapshot.",
    )
    p_snap_res.add_argument(
        "--database-url",
        type=str,
        default=os.getenv(
            "DATABASE_URL", "cockroachdb+asyncpg://root@localhost:26257/caatch"
        ),
    )
    p_snap_res.add_argument("--version", type=str, default="latest")
    p_snap_res.add_argument(
        "--clear",
        action="store_true",
        help="Delete existing rows in reverse FK order before restoring.",
    )
    p_snap_res.add_argument("--batch-size", type=int, default=1000)
    p_snap_res.add_argument("--concurrency", type=int, default=4)
    p_snap_res.add_argument("--skip-verify", action="store_true")

    snap_sub.add_parser("list", help="List all versioned database snapshots on disk.")

    p_snap_ver = snap_sub.add_parser(
        "verify", help="Verify SHA-256 checksums and row counts of a disk snapshot."
    )
    p_snap_ver.add_argument("--version", type=str, default="latest")

    p_snap_diff = snap_sub.add_parser(
        "diff", help="Compare table counts and checksums between two snapshot versions."
    )
    p_snap_diff.add_argument("version_a", type=str)
    p_snap_diff.add_argument("version_b", type=str)

    p_snap_prune = snap_sub.add_parser(
        "prune", help="Delete older snapshot versions keeping the newest N."
    )
    p_snap_prune.add_argument("--keep", type=int, default=10)

    # find-duplicate-people
    p_dup_people = subparsers.add_parser(
        "find-duplicate-people",
        help="Discover potential duplicate Person pairs using pretrained multilingual bio embeddings for /admin review.",
    )
    p_dup_people.add_argument(
        "--database-url",
        type=str,
        default=os.getenv(
            "DATABASE_URL", "cockroachdb+asyncpg://root@localhost:26257/caatch"
        ),
    )
    p_dup_people.add_argument("--max-people", type=int, default=6000)
    p_dup_people.add_argument("--min-score", type=float, default=0.72)
    p_dup_people.add_argument("--min-bio-cosine", type=float, default=0.80)
    p_dup_people.add_argument("--max-candidates", type=int, default=300)

    # normalize-storyline-titles
    p_norm_sl = subparsers.add_parser(
        "normalize-storyline-titles",
        help="Unify active artificial Storyline titles & descriptions into one language (default: en) + i18n_json.",
    )
    p_norm_sl.add_argument(
        "--database-url",
        type=str,
        default=os.getenv(
            "DATABASE_URL", "cockroachdb+asyncpg://root@localhost:26257/caatch"
        ),
    )
    p_norm_sl.add_argument(
        "--language",
        type=str,
        default=os.getenv("CAATCH_STORYLINE_LANGUAGE", "en"),
        help="Target ISO-639-1 language for primary Storyline titles (default: en).",
    )

    # prune-empty-storylines
    p_prune_sl = subparsers.add_parser(
        "prune-empty-storylines",
        help="Prune all orphaned empty Storylines (subevent_count=0) and refresh affected feed projections.",
    )
    p_prune_sl.add_argument(
        "--database-url",
        type=str,
        default=os.getenv(
            "DATABASE_URL", "cockroachdb+asyncpg://root@localhost:26257/caatch"
        ),
    )

    # regenerate-storylines (LLM-backed 1-2 sentence Storyline title & summary backfill)
    p_regen_sl = subparsers.add_parser(
        "regenerate-storylines",
        help="Resumably regenerate Storyline titles & summaries into distinctive 1-2 sentence English using Qwen/LLM.",
    )
    p_regen_sl.add_argument(
        "--database-url",
        type=str,
        default=os.getenv(
            "DATABASE_URL", "cockroachdb+asyncpg://root@localhost:26257/caatch"
        ),
    )
    p_regen_sl.add_argument(
        "--provider",
        type=str,
        default=os.getenv("CAATCH_STORYLINE_LLM_PROVIDER", "ollama"),
    )
    p_regen_sl.add_argument(
        "--model",
        type=str,
        default=os.getenv("CAATCH_STORYLINE_LLM_MODEL", "qwen2.5:1.5b"),
    )
    p_regen_sl.add_argument(
        "--api-base",
        type=str,
        default=os.getenv(
            "CAATCH_STORYLINE_LLM_API_BASE", "http://caatch-ollama:11434"
        ),
    )
    p_regen_sl.add_argument("--language", type=str, default="en")
    p_regen_sl.add_argument("--min-subevents", type=int, default=1)
    p_regen_sl.add_argument("--limit", type=int, default=0)
    p_regen_sl.add_argument("--concurrency", type=int, default=4)
    p_regen_sl.add_argument("--threads", type=int, default=6)
    p_regen_sl.add_argument("--timeout", type=float, default=60.0)
    p_regen_sl.add_argument("--refresh-every", type=int, default=80)
    p_regen_sl.add_argument("--force", action="store_true")

    # poland-history (20-30 year Polish historical timeline & press backfill)
    p_pl_hist = subparsers.add_parser(
        "poland-history",
        help="Ingest 20-30 years of Polish historical timelines & press (Sejm Terms 3-10, EN/PL Wikipedia, Portal:Current_events, GDELT 1.0).",
    )
    p_pl_hist.add_argument(
        "--start-year",
        type=int,
        default=2006,
        help="First year to backfill (default: 2006; supports back to 1996).",
    )
    p_pl_hist.add_argument(
        "--end-year",
        type=int,
        default=2026,
        help="Last year to backfill (default: 2026).",
    )
    p_pl_hist.add_argument(
        "--sources",
        type=str,
        default=",".join(ALL_HISTORY_SOURCES),
        help=f"Comma-separated sources from {','.join(ALL_HISTORY_SOURCES)} (default: all).",
    )
    p_pl_hist.add_argument(
        "--gdelt-step-days",
        type=int,
        default=7,
        help="Sample 1 GDELT 1.0 daily archive every N days from 2013-04..end-year (default: 7).",
    )
    p_pl_hist.add_argument("--gdelt-min-mentions", type=int, default=8)
    p_pl_hist.add_argument("--gdelt-max-events-per-day", type=int, default=50)
    p_pl_hist.add_argument("--sejm-enrich-wikipedia", action="store_true")
    p_pl_hist.add_argument("--skip-precompute", action="store_true")
    _add_storage_target_args(
        p_pl_hist, default_target="both", include_database_url=True
    )

    # run (consolidated 4-pipeline K8s CronJob entrypoint)
    p_run = subparsers.add_parser(
        "run",
        help="Execute one of the 4 consolidated Kubernetes CronJob pipelines.",
    )
    p_run.add_argument(
        "pipeline",
        choices=list(CONSOLIDATED_PIPELINES),
        help="Consolidated pipeline: projections | live-sync | graph-maintenance | quality-backup.",
    )
    p_run.add_argument(
        "--database-url",
        type=str,
        default=os.getenv(
            "DATABASE_URL", "cockroachdb+asyncpg://root@localhost:26257/caatch"
        ),
    )
    p_run.add_argument("--config", type=Path, default=DEFAULT_CONFIG_PATH)
    p_run.add_argument("--sink", action="append", dest="sinks", default=None)
    p_run.add_argument("--auto-load", action="store_true")
    p_run.add_argument("--stale-weights-hours", type=float, default=6.0)
    p_run.add_argument("--weight-batch-size", type=int, default=500)
    p_run.add_argument("--dedup-max-merges", type=int, default=500)
    p_run.add_argument("--enrich-limit", type=int, default=300)
    p_run.add_argument("--dup-max-people", type=int, default=6000)
    p_run.add_argument("--similarity-top-k", type=int, default=15)
    p_run.add_argument("--similarity-min-score", type=float, default=0.10)
    p_run.add_argument("--quality-min-score", type=float, default=75.0)
    p_run.add_argument("--fail-on-error", action="store_true")
    p_run.add_argument("--prune-raw-days", type=float, default=14.0)
    p_run.add_argument(
        "--snapshot-format",
        choices=list(SUPPORTED_DISK_FORMATS),
        default="parquet",
    )
    p_run.add_argument("--snapshot-keep-latest", type=int, default=10)
    p_run.add_argument("--skip-snapshot", action="store_true")

    # stage (single SQL batch stage entrypoint)
    p_stage = subparsers.add_parser(
        "stage",
        help="Execute a single SQL batch stage directly against DATABASE_URL.",
    )
    p_stage.add_argument("stage_name", choices=list(BATCH_STAGES))
    p_stage.add_argument(
        "--database-url",
        type=str,
        default=os.getenv(
            "DATABASE_URL", "cockroachdb+asyncpg://root@localhost:26257/caatch"
        ),
    )
    p_stage.add_argument("--limit", type=int, default=400)
    p_stage.add_argument("--stale-after-hours", type=float, default=None)
    p_stage.add_argument("--batch-size", type=int, default=500)
    p_stage.add_argument("--max-merges", type=int, default=500)
    p_stage.add_argument("--dry-run", action="store_true")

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
    configure_pipeline_logging("pipelines")
    cmd_label = (argv or sys.argv[1:])[0] if (argv or sys.argv[1:]) else "unknown"

    def _handle_term(signum: int, _frame: Any) -> None:
        sig_name = signal.Signals(signum).name
        pipeline_logger.error(
            "Pipeline CLI command '%s' received %s — flushing logs before exit",
            cmd_label,
            sig_name,
            extra={
                "event": {
                    "kind": "pipeline_error",
                    "category": "pipeline",
                    "outcome": "failure",
                },
                "error": {
                    "type": "SignalTerminated",
                    "message": f"Terminated by {sig_name} (possible Kubernetes activeDeadlineSeconds timeout)",
                },
            },
        )
        shutdown_pipeline_logging()
        raise SystemExit(128 + signum)

    prev_sigterm = None
    if hasattr(signal, "SIGTERM"):
        try:
            prev_sigterm = signal.signal(signal.SIGTERM, _handle_term)
        except ValueError:
            prev_sigterm = None

    try:
        return _main_impl(argv)
    except SystemExit:
        raise
    except Exception as exc:
        tb_str = traceback.format_exc()
        pipeline_logger.error(
            "Fatal unhandled error in caatch-pipelines '%s': %s: %s",
            cmd_label,
            type(exc).__name__,
            exc,
            extra={
                "event": {
                    "kind": "pipeline_error",
                    "category": "pipeline",
                    "outcome": "failure",
                },
                "error": {
                    "type": type(exc).__name__,
                    "message": str(exc)[:1000],
                    "stack_trace": tb_str[-8000:],
                },
            },
        )
        return 1
    finally:
        if prev_sigterm is not None and hasattr(signal, "SIGTERM"):
            with suppress(ValueError):
                signal.signal(signal.SIGTERM, prev_sigterm)
        shutdown_pipeline_logging()


def _main_impl(argv: list[str] | None = None) -> int:
    parser = _build_parser()
    args = parser.parse_args(argv)
    store = ParquetStore(args.data_dir)
    snapshots_dir = args.data_dir / "snapshots"

    def _sinks_for_target(
        explicit_sinks: list[str] | None,
        *,
        target: str,
        disk_format: str,
        auto_load: bool,
        database_url: str,
    ) -> tuple[list[str], bool]:
        mode, fmt = resolve_storage_target(target, disk_format)
        sinks = list(explicit_sinks or [])
        if not sinks:
            if mode == "cockroach":
                sinks = [database_url]
            elif mode == "disk":
                sinks = (
                    ["parquet"]
                    if fmt == "parquet"
                    else [f"jsonl://{args.data_dir / 'stream' / 'events.jsonl'}"]
                )
            else:
                disk_sink = (
                    "parquet"
                    if fmt == "parquet"
                    else f"jsonl://{args.data_dir / 'stream' / 'events.jsonl'}"
                )
                sinks = [disk_sink, database_url]
        eff_auto_load = bool(auto_load or mode in ("cockroach", "both"))
        if eff_auto_load and database_url and database_url not in sinks:
            sinks.append(database_url)
        return sinks, eff_auto_load

    def _run_sql_stage_sync(
        database_url: str, stage_name: str, **stage_kwargs: Any
    ) -> dict[str, Any]:
        async def _exec() -> dict[str, Any]:
            eng = create_pipeline_engine(database_url)
            try:
                async with create_pipeline_session_factory(eng)() as session:
                    return await run_batch_stage(session, stage_name, **stage_kwargs)
            finally:
                await eng.dispose()

        return asyncio.run(_exec())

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
            eff_sinks, eff_auto_load = _sinks_for_target(
                args.sinks,
                target=args.target,
                disk_format=args.disk_format,
                auto_load=args.auto_load,
                database_url=args.database_url,
            )
            policy = RetryPolicy(
                max_attempts=args.max_retries,
                base_delay_seconds=args.backoff_base,
                max_delay_seconds=args.backoff_max,
            )
            stream_res = asyncio.run(
                run_stream_cycle(
                    cfg,
                    store,
                    sink_specs=eff_sinks,
                    include_wikidata=args.include_wikidata,
                    auto_backfill=True,
                    database_url=args.database_url,
                    auto_load=eff_auto_load,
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
            if args.save_snapshot:
                mode, fmt = resolve_storage_target(args.target, args.disk_format)
                if mode in ("cockroach", "both"):
                    snap = asyncio.run(
                        export_db_snapshot(
                            args.database_url,
                            snapshots_dir,
                            version=args.output_version,
                            fmt=fmt,
                            source_pipeline="ingest_stream",
                        )
                    )
                else:
                    snap = materialize_processed_to_snapshot(
                        store,
                        snapshots_dir=snapshots_dir,
                        version=args.output_version,
                        fmt=fmt,
                        source_pipeline="ingest_stream",
                    )
                print(
                    f"Disk snapshot      : {snap.version} ({snap.format}, {snap.total_rows} rows)"
                )
            return 0 if stream_res.slices_failed == 0 else 2

        result = asyncio.run(
            run_ingest(
                cfg,
                store,
                incremental=not args.full,
                check_updates=args.check_updates,
            )
        )
        mode, fmt = resolve_storage_target(args.target, args.disk_format)
        if mode in ("cockroach", "both"):
            asyncio.run(
                load_parquet_to_database(store, args.database_url, incremental=True)
            )
            asyncio.run(sync_reference_data_for_url(args.database_url))
        if args.save_snapshot or mode in ("disk", "both"):
            snap = materialize_processed_to_snapshot(
                store,
                snapshots_dir=snapshots_dir,
                version=args.output_version,
                fmt=fmt,
                source_pipeline="ingest",
            )
            print(
                f"Disk snapshot      : {snap.version} ({snap.format}, {snap.total_rows} rows)"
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
        eff_sinks, eff_auto_load = _sinks_for_target(
            args.sinks,
            target=args.target,
            disk_format=args.disk_format,
            auto_load=args.auto_load,
            database_url=args.database_url,
        )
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
                sink_specs=eff_sinks,
                include_wikidata_every=args.wikidata_every,
                compact_every=args.compact_every,
                prune_raw_days=args.prune_raw_days,
                database_url=args.database_url,
                auto_load=eff_auto_load,
                retry_policy=policy,
                max_cycles=args.max_cycles,
            )
        )
        print(f"Watch daemon stopped cleanly after {cycles} cycle(s).")
        return 0

    if args.command == "extraction-dataset":
        manifest = export_jsonl_dataset(
            args.output_dir,
            seed=args.seed,
            num_examples=args.num_examples,
            dataset_version=args.version,
        )
        print(f"Dataset directory  : {args.output_dir}")
        print(f"Version / Seed     : {manifest.dataset_version} / {manifest.seed}")
        print(f"Train / Eval rows  : {manifest.train_count} / {manifest.eval_count}")
        print(f"Train SHA-256      : {manifest.train_sha256}")
        print(f"Eval SHA-256       : {manifest.eval_sha256}")
        return 0

    if args.command == "extraction-benchmark":
        _, eval_examples = generate_extraction_dataset(
            seed=args.seed, num_examples=args.num_examples
        )
        ext_cfg = ExtractionConfig(
            enabled=True,
            llm=LLMProviderConfig(
                provider=args.provider,
                model=args.model,
                api_base=args.api_base,
            ),
        )

        async def _run_bench():
            extractor = ArticleLinkExtractor(ext_cfg)
            try:
                return await evaluate_extractor(extractor, eval_examples)
            finally:
                await extractor.aclose()

        report = asyncio.run(_run_bench())
        print(f"Provider           : {report.provider_name}")
        print(f"Examples evaluated : {report.examples_evaluated}")
        print(
            f"Precision / Recall : {report.precision:.3f} / {report.recall:.3f} (F1={report.f1:.3f})"
        )
        print(
            f"TP / FP / FN       : {report.true_positives} / {report.false_positives} / {report.false_negatives}"
        )
        print(f"LLM calls / tokens : {report.llm_calls} / {report.total_tokens_est}")
        return 0

    if args.command == "wiki-events":
        cfg = SeedConfig.from_yaml(args.config)
        if args.scopes is not None:
            cfg.filter.scopes = args.scopes
        resolved = cfg.filter.resolve()
        known_by_name = _known_entities_by_name(store)

        async def _run_wiki_ev():
            async with WikiCurrentEventsClient(cfg.fetch) as client:
                return await client.fetch_range(
                    days=args.days,
                    known_by_name=known_by_name,
                    allowed_countries=(
                        None if resolved.is_worldwide else resolved.country_iso2
                    ),
                )

        we_res = asyncio.run(_run_wiki_ev())
        if we_res.dataset.entities.height > 0:
            store.append_batch(we_res.dataset, run_id=f"wiki_events_{args.days}d")
        print(f"Active filter      : {resolved.summary()}")
        print(f"Portal days scanned: {we_res.days_fetched}")
        print(f"Curated events     : {we_res.events_extracted}")
        print(f"Cited publications : {we_res.publications_extracted}")
        print(f"Connections        : {we_res.dataset.connections.height}")
        print(f"Provenance links   : {we_res.dataset.sources.height}")
        return 0

    if args.command == "backfill":
        cfg = SeedConfig.from_yaml(args.config)
        if args.scopes is not None:
            cfg.filter.scopes = args.scopes
        if args.countries is not None:
            cfg.filter.countries = args.countries
        if args.no_wikipedia:
            cfg.fetch.enrich_wikipedia = False
        if args.gdelt_max_events is not None:
            cfg.gdelt.max_events = args.gdelt_max_events
        if args.gdelt_min_mentions is not None:
            cfg.gdelt.min_mentions = args.gdelt_min_mentions
        sinks, _ = _sinks_for_target(
            args.sinks,
            target=args.target,
            disk_format=args.disk_format,
            auto_load=args.auto_load,
            database_url=args.database_url,
        )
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
                step_minutes=max(15, round(args.step_hours * 60)),
                concurrency=max(1, args.concurrency),
                retry_policy=policy,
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

    if args.command == "refresh-weights":
        mode, fmt = resolve_storage_target(args.target, args.disk_format)
        if mode == "disk":
            stats_dict, out_snap = run_refresh_weights_on_disk(
                snapshots_dir,
                input_version=args.snapshot_version,
                output_version=args.output_version,
                fmt=fmt,
            )
            print(f"Weight pipeline mode : {stats_dict.get('mode')}")
            print(f"Links processed      : {stats_dict.get('links_processed')}")
            print(f"Links updated        : {stats_dict.get('links_updated')}")
            print(f"Entities updated     : {stats_dict.get('entities_updated')}")
            print(f"Disk snapshot        : {out_snap.version} ({out_snap.format})")
            print(f"Duration (ms)        : {stats_dict.get('duration_ms')}")
            return 0
        stats_dict = _run_sql_stage_sync(
            args.database_url,
            "refresh_weights",
            stale_after_hours=args.stale_after_hours,
            batch_size=args.batch_size,
        )
        print(f"Weight pipeline mode : {stats_dict.get('mode')}")
        print(f"Links processed      : {stats_dict.get('links_processed')}")
        print(f"Links updated        : {stats_dict.get('links_updated')}")
        print(f"Entities updated     : {stats_dict.get('entities_updated')}")
        print(f"Batches              : {stats_dict.get('batches')}")
        print(f"Duration (ms)        : {stats_dict.get('duration_ms')}")
        if mode == "both":
            snap = asyncio.run(
                export_db_snapshot(
                    args.database_url,
                    snapshots_dir,
                    version=args.output_version,
                    fmt=fmt,
                    source_pipeline="refresh_weights",
                )
            )
            print(
                f"Disk snapshot        : {snap.version} ({snap.format}, {snap.total_rows} rows)"
            )
        return 0

    if args.command == "deduplicate":
        mode, fmt = resolve_storage_target(args.target, args.disk_format)
        if mode == "disk":
            dstats, dedup_snap = run_deduplicate_on_disk(
                snapshots_dir,
                input_version=args.snapshot_version,
                output_version=args.output_version,
                fmt=fmt,
                entity_type=args.entity_type,
                dry_run=args.dry_run,
                max_merges=args.max_merges,
            )
            print(f"Dedup dry_run        : {dstats.get('dry_run')}")
            print(f"Candidates evaluated : {dstats.get('candidates_evaluated')}")
            print(f"Clusters found       : {dstats.get('clusters_found')}")
            print(f"Entities merged      : {dstats.get('entities_merged')}")
            print(f"Connections relinked : {dstats.get('connections_relinked')}")
            print(f"Sources relinked     : {dstats.get('sources_relinked')}")
            if dedup_snap is not None:
                print(
                    f"Disk snapshot        : {dedup_snap.version} ({dedup_snap.format})"
                )
            print(f"Duration (ms)        : {dstats.get('duration_ms')}")
            return 0
        dstats = _run_sql_stage_sync(
            args.database_url,
            "deduplicate",
            entity_type=args.entity_type,
            min_similarity=args.min_similarity,
            dry_run=args.dry_run,
            max_merges=args.max_merges,
        )
        print(f"Dedup dry_run        : {dstats.get('dry_run')}")
        print(f"Candidates evaluated : {dstats.get('candidates_evaluated')}")
        print(f"Clusters found       : {dstats.get('clusters_found')}")
        print(f"Entities merged      : {dstats.get('entities_merged')}")
        print(f"Connections relinked : {dstats.get('connections_relinked')}")
        print(f"Sources relinked     : {dstats.get('sources_relinked')}")
        print(f"Duration (ms)        : {dstats.get('duration_ms')}")
        if mode == "both" and not args.dry_run:
            snap = asyncio.run(
                export_db_snapshot(
                    args.database_url,
                    snapshots_dir,
                    version=args.output_version,
                    fmt=fmt,
                    source_pipeline="deduplicate",
                )
            )
            print(
                f"Disk snapshot        : {snap.version} ({snap.format}, {snap.total_rows} rows)"
            )
        return 0

    if args.command == "compute-similarities":
        mode, fmt = resolve_storage_target(args.target, args.disk_format)
        if mode == "disk":
            sstats, out_snap = run_compute_similarities_on_disk(
                snapshots_dir,
                input_version=args.snapshot_version,
                output_version=args.output_version,
                fmt=fmt,
                top_k=args.top_k,
                min_score=args.min_score,
            )
            print(f"People processed     : {sstats.get('people_processed')}")
            print(f"Vectors stored       : {sstats.get('vectors_stored')}")
            print(f"Similarity pairs     : {sstats.get('similarity_pairs_stored')}")
            print(f"Disk snapshot        : {out_snap.version} ({out_snap.format})")
            print(f"Duration (ms)        : {sstats.get('duration_ms')}")
            return 0
        sstats = _run_sql_stage_sync(
            args.database_url,
            "compute_similarities",
            top_k=args.top_k,
            min_score=args.min_score,
        )
        print(f"People processed     : {sstats.get('people_processed')}")
        print(f"Vectors stored       : {sstats.get('vectors_stored')}")
        print(f"Similarity pairs     : {sstats.get('similarity_pairs_stored')}")
        print(
            f"Vector version/dim   : {sstats.get('vector_version')} ({sstats.get('vector_dim')}d)"
        )
        print(f"Duration (ms)        : {sstats.get('duration_ms')}")
        if mode == "both":
            snap = asyncio.run(
                export_db_snapshot(
                    args.database_url,
                    snapshots_dir,
                    version=args.output_version,
                    fmt=fmt,
                    source_pipeline="compute_similarities",
                )
            )
            print(
                f"Disk snapshot        : {snap.version} ({snap.format}, {snap.total_rows} rows)"
            )
        return 0

    if args.command == "enrich-descriptions":
        mode, fmt = resolve_storage_target(args.target, args.disk_format)
        if mode == "disk":
            estats, out_snap = run_enrich_descriptions_on_disk(
                snapshots_dir,
                input_version=args.snapshot_version,
                output_version=args.output_version,
                fmt=fmt,
                entity_type=args.entity_type,
                limit=args.limit,
                clear_placeholders=not args.keep_placeholders,
            )
            print(f"Candidates scanned   : {estats.get('candidates_scanned')}")
            print(f"Enriched with bios   : {estats.get('enriched_count')}")
            print(f"Placeholders cleared : {estats.get('placeholders_cleared')}")
            print(f"Disk snapshot        : {out_snap.version} ({out_snap.format})")
            print(f"Duration (ms)        : {estats.get('duration_ms')}")
            return 0
        estats = _run_sql_stage_sync(
            args.database_url,
            "enrich_descriptions",
            entity_type=args.entity_type,
            limit=args.limit,
            clear_placeholders=not args.keep_placeholders,
        )
        print(f"Candidates scanned   : {estats.get('candidates_scanned')}")
        print(f"Enriched with bios   : {estats.get('enriched_count')}")
        print(f"Placeholders cleared : {estats.get('placeholders_cleared')}")
        print(f"Wikipedia sources    : {estats.get('sources_added')}")
        print(f"Duration (ms)        : {estats.get('duration_ms')}")
        if mode == "both":
            snap = asyncio.run(
                export_db_snapshot(
                    args.database_url,
                    snapshots_dir,
                    version=args.output_version,
                    fmt=fmt,
                    source_pipeline="enrich_descriptions",
                )
            )
            print(
                f"Disk snapshot        : {snap.version} ({snap.format}, {snap.total_rows} rows)"
            )
        return 0

    if args.command == "promote-publications":
        mode, fmt = resolve_storage_target(args.target, args.disk_format)
        if mode == "disk":
            pstats, out_snap = run_promote_publications_on_disk(
                snapshots_dir,
                input_version=args.snapshot_version,
                output_version=args.output_version,
                fmt=fmt,
                limit=args.limit,
            )
            print(f"Sources scanned      : {pstats.get('sources_scanned')}")
            print(f"Publications created : {pstats.get('publications_created')}")
            print(f"Publications reused  : {pstats.get('publications_reused')}")
            print(f"MENTIONS created     : {pstats.get('mentions_created')}")
            print(f"Disk snapshot        : {out_snap.version} ({out_snap.format})")
            print(f"Duration (ms)        : {pstats.get('duration_ms')}")
            return 0
        pstats = _run_sql_stage_sync(
            args.database_url,
            "promote_publications",
            limit=args.limit,
        )
        print(f"Sources scanned      : {pstats.get('sources_scanned')}")
        print(f"Publications created : {pstats.get('publications_created')}")
        print(f"Publications reused  : {pstats.get('publications_reused')}")
        print(f"MENTIONS created     : {pstats.get('mentions_created')}")
        print(f"Duration (ms)        : {pstats.get('duration_ms')}")
        if mode == "both":
            snap = asyncio.run(
                export_db_snapshot(
                    args.database_url,
                    snapshots_dir,
                    version=args.output_version,
                    fmt=fmt,
                    source_pipeline="promote_publications",
                )
            )
            print(
                f"Disk snapshot        : {snap.version} ({snap.format}, {snap.total_rows} rows)"
            )
        return 0

    if args.command == "quality-check":
        mode, _fmt = resolve_storage_target(args.target, args.disk_format)
        if mode == "disk":
            qreport = run_quality_check_on_disk(
                snapshots_dir, input_version=args.snapshot_version
            )
        else:
            qreport = _run_sql_stage_sync(args.database_url, "quality_check")
        status = str(qreport.get("overall_status", "fail"))
        raw_score = qreport.get("overall_score", 0.0)
        score = float(raw_score) if isinstance(raw_score, (int, float, str)) else 0.0
        print(
            f"Quality status       : {status.upper()} "
            f"(score={score:.2f}/100, duration={qreport.get('duration_ms')}ms)"
        )
        print(
            f"Checks summary       : pass={qreport.get('passed_checks')}, "
            f"warn={qreport.get('warned_checks')}, fail={qreport.get('failed_checks')}"
        )
        checks = qreport.get("checks", [])
        if isinstance(checks, list):
            for chk in checks:
                if not isinstance(chk, dict):
                    continue
                chk_raw = chk.get("score", 0.0)
                chk_score = (
                    float(chk_raw) if isinstance(chk_raw, (int, float, str)) else 0.0
                )
                print(
                    f"  [{str(chk.get('status', '')).upper():4s}] "
                    f"{chk.get('name', '')!s:32s} "
                    f"{chk_score:6.1f}/100  "
                    f"{chk.get('summary', '')}"
                )
        if args.fail_on_error and (status == "fail" or score < args.min_score):
            return 2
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
        ref_stats = asyncio.run(sync_reference_data_for_url(args.database_url))
        load_mode = "incremental" if load_stats.incremental else "full"
        print(f"Load mode          : {load_mode}")
        print(f"Loaded entities    : {load_stats.entities_loaded}")
        print(f"Loaded connections : {load_stats.connections_loaded}")
        print(f"Loaded sources     : {load_stats.sources_loaded}")
        if ref_stats is not None:
            print(f"YAML reference sync: {ref_stats}")
        return 0

    if args.command == "precompute":
        mode, fmt = resolve_storage_target(args.target, args.disk_format)
        base_llm_cfg = StorylineLLMConfig.from_env()
        llm_cfg = StorylineLLMConfig(
            provider=(args.storyline_llm_provider or base_llm_cfg.provider),
            model=(args.storyline_llm_model or base_llm_cfg.model),
            api_base=(args.storyline_llm_api_base or base_llm_cfg.api_base),
            api_key_env=base_llm_cfg.api_key_env,
            model_path=base_llm_cfg.model_path,
            temperature=base_llm_cfg.temperature,
            max_output_tokens=base_llm_cfg.max_output_tokens,
            timeout_seconds=base_llm_cfg.timeout_seconds,
            max_llm_calls_per_run=(
                args.storyline_llm_max_calls
                if args.storyline_llm_max_calls is not None
                else base_llm_cfg.max_llm_calls_per_run
            ),
            min_subevents_for_llm=base_llm_cfg.min_subevents_for_llm,
            cpu_threads=base_llm_cfg.cpu_threads,
        )
        if mode == "disk":
            pc_dict, out_snap = asyncio.run(
                run_precompute_on_disk(
                    snapshots_dir,
                    input_version=args.snapshot_version,
                    output_version=args.output_version,
                    fmt=fmt,
                    lookback_hours=args.lookback_hours,
                    min_parent_subevents=args.min_parent_subevents,
                    max_people_storylines=(
                        0 if args.dirty_only else args.max_people_storylines
                    ),
                    storyline_llm_config=llm_cfg,
                )
            )
            print(f"Precompute mode      : disk:{fmt}")
            print(f"Events embedded      : {pc_dict.get('events_embedded')}")
            print(
                f"Parents / Subevents  : {pc_dict.get('parent_events_upserted')} / "
                f"{pc_dict.get('subevents_grouped')} (classified={pc_dict.get('events_classified')})"
            )
            print(
                f"Disk snapshot        : {out_snap.version} ({out_snap.format}, {out_snap.total_rows} rows)"
            )
            print(f"Duration (ms)        : {pc_dict.get('duration_ms')}")
            return 0
        pc_stats = asyncio.run(
            run_ingestion_precompute(
                args.database_url,
                drain_queue=True,
                cluster_unembedded=not args.dirty_only,
                lookback_hours=args.lookback_hours,
                max_publications=args.max_publications,
                limit_event_projections=(
                    0 if args.dirty_only else args.limit_event_projections
                ),
                limit_person_projections=(
                    0 if args.dirty_only else args.limit_person_projections
                ),
                group_parent_events=True,
                min_parent_subevents=args.min_parent_subevents,
                max_people_storylines=(
                    0 if args.dirty_only else args.max_people_storylines
                ),
                rebuild_storylines=bool(
                    args.rebuild_storylines and not args.dirty_only
                ),
                storyline_llm_config=llm_cfg,
            )
        )
        print(f"Queue items drained  : {pc_stats.queue_items_drained}")
        print(f"Media ratings sync   : {pc_stats.media_ratings_applied}")
        print(
            f"Pubs / Evs embedded  : {pc_stats.publications_embedded} / {pc_stats.events_embedded}"
        )
        print(f"Event links created  : {pc_stats.event_links_created}")
        print(
            f"Parents / Subevents  : {pc_stats.parent_events_upserted} / {pc_stats.subevents_grouped} "
            f"(classified={pc_stats.events_classified})"
        )
        print(f"Event projections    : {pc_stats.event_projections_written}")
        print(f"Person projections   : {pc_stats.person_projections_written}")
        print(f"Smart ranks updated  : {pc_stats.smart_ranks_updated}")
        print(f"Duration (ms)        : {pc_stats.duration_ms}")
        if mode == "both":
            snap = asyncio.run(
                export_db_snapshot(
                    args.database_url,
                    snapshots_dir,
                    version=args.output_version,
                    fmt=fmt,
                    source_pipeline="precompute",
                )
            )
            print(
                f"Disk snapshot        : {snap.version} ({snap.format}, {snap.total_rows} rows)"
            )
        return 0

    if args.command == "snapshot":
        if args.snapshot_action == "export":
            snap_manifest = asyncio.run(
                export_db_snapshot(
                    args.database_url,
                    snapshots_dir,
                    version=args.version,
                    fmt=args.disk_format,
                    include_users=args.include_users,
                    notes=args.notes,
                )
            )
            print(f"Snapshot version   : {snap_manifest.version}")
            print(f"Format             : {snap_manifest.format}")
            print(f"Alembic revision   : {snap_manifest.alembic_revision}")
            print(
                f"Total rows / bytes : {snap_manifest.total_rows:,} / {snap_manifest.total_bytes:,}"
            )
            for tname, tmeta in snap_manifest.tables.items():
                print(
                    f"  {tname:26s} {tmeta.row_count:>9,d} rows  {tmeta.byte_size:>10,d} B  sha256={tmeta.sha256[:12]}"
                )
            if args.prune_keep is not None:
                removed = prune_snapshots(snapshots_dir, keep_latest=args.prune_keep)
                print(f"Pruned snapshots   : {removed}")
            return 0

        if args.snapshot_action == "restore":
            rstats = asyncio.run(
                restore_db_snapshot(
                    args.database_url,
                    snapshots_dir,
                    version=args.version,
                    clear=args.clear,
                    batch_size=args.batch_size,
                    concurrency=args.concurrency,
                    verify_checksums=not args.skip_verify,
                )
            )
            print(f"Restored version   : {rstats.version} ({rstats.format})")
            print(f"Total rows         : {rstats.total_rows_restored:,}")
            print(f"Duration (ms)      : {rstats.duration_ms}")
            for tname, cnt in rstats.tables_restored.items():
                print(f"  {tname:26s} {cnt:>9,d} rows")
            return 0

        if args.snapshot_action == "list":
            snaps = list_snapshots(snapshots_dir)
            if not snaps:
                print(f"No snapshots stored under {snapshots_dir}")
                return 0
            print(
                f"{'VERSION':22s} {'FORMAT':8s} {'PIPELINE':20s} {'ROWS':>10s} {'BYTES':>11s}  CREATED_AT"
            )
            print("-" * 96)
            for item in snaps:
                print(
                    f"{item.get('version', '')!s:22s} "
                    f"{item.get('format', '')!s:8s} "
                    f"{item.get('source_pipeline', '')!s:20s} "
                    f"{int(item.get('total_rows', 0)):>10,d} "
                    f"{int(item.get('total_bytes', 0)):>11,d}  "
                    f"{item.get('created_at', '')}"
                )
            return 0

        if args.snapshot_action == "verify":
            ver_res = verify_snapshot(snapshots_dir, version=args.version)
            print(
                f"Snapshot {ver_res.version}: {'VALID' if ver_res.valid else 'INVALID'} "
                f"({ver_res.checked_tables} tables, {ver_res.total_rows:,} rows)"
            )
            for err in ver_res.errors:
                print(f"  ERROR: {err}")
            return 0 if ver_res.valid else 2

        if args.snapshot_action == "diff":
            dres = diff_snapshots(snapshots_dir, args.version_a, args.version_b)
            print(
                f"Diff {dres['version_a']} -> {dres['version_b']} "
                f"(total rows: {dres['total_rows_a']:,} -> {dres['total_rows_b']:,}, "
                f"delta={dres['total_row_delta']:+,d})"
            )
            for tname, tdelta in dres["tables"].items():
                marker = "*" if tdelta["changed"] else " "
                print(
                    f"  {marker} {tname:26s} {tdelta['rows_a']:>9,d} -> {tdelta['rows_b']:>9,d} ({tdelta['row_delta']:+,d})"
                )
            return 0

        if args.snapshot_action == "prune":
            removed = prune_snapshots(snapshots_dir, keep_latest=args.keep)
            print(f"Pruned {removed} older snapshot(s), kept latest {args.keep}.")
            return 0

    if args.command == "find-duplicate-people":
        dup_stats = asyncio.run(
            discover_duplicate_people_sql(
                args.database_url,
                max_people=args.max_people,
                min_score=args.min_score,
                min_bio_cosine=args.min_bio_cosine,
                max_candidates=args.max_candidates,
            )
        )
        print(f"People loaded        : {dup_stats.people_loaded:,}")
        print(f"Bios embedded (ONNX) : {dup_stats.bios_embedded:,}")
        print(f"Cached bio vectors   : {dup_stats.cached_vectors_used:,}")
        print(f"Pairs evaluated      : {dup_stats.pairs_evaluated:,}")
        print(f"Candidates upserted  : {dup_stats.candidates_upserted:,}")
        print(f"Duration (ms)        : {dup_stats.duration_ms}")
        return 0

    if args.command == "normalize-storyline-titles":
        nstats = asyncio.run(
            normalize_existing_storyline_titles_sql(
                args.database_url,
                target_language=args.language,
            )
        )
        print(f"Empty pruned       : {nstats.get('empty_storylines_pruned', 0):,}")
        print(f"Storylines scanned : {nstats['storylines_scanned']:,}")
        print(f"Storylines updated : {nstats['storylines_updated']:,}")
        return 0

    if args.command == "prune-empty-storylines":
        run_uid = str(uuid.uuid4())

        async def _prune_and_refresh() -> dict[str, int]:
            dsn = (
                args.database_url.replace("cockroachdb+asyncpg://", "postgresql://")
                .replace("postgresql+asyncpg://", "postgresql://")
                .replace("cockroachdb://", "postgresql://")
            )
            pool = await asyncpg.create_pool(dsn, min_size=1, max_size=4)
            try:
                async with pool.acquire() as conn:
                    res = await prune_empty_storylines_on_conn(
                        conn, reconcile_counts=True, pool=pool, concurrency=4
                    )
                    affected = sorted(res["affected_person_ids"])
                    p_written = 0
                    if affected:
                        pipeline_logger.info(
                            "Refreshing %d affected person feed projections",
                            len(affected),
                        )
                        p_written, _ = await precompute_person_feed_projections(
                            conn, person_ids=affected
                        )
                    pipeline_logger.info("Refreshing homepage feed scope rankings")
                    scope_rows = await precompute_person_feed_scope_rankings(
                        conn, force_refresh_projections=True
                    )
                    await precompute_admin_overview_projection(conn)
                    return {
                        "empty_storylines_pruned": int(res["empty_storylines_pruned"]),
                        "affected_people": len(affected),
                        "person_projections_refreshed": p_written,
                        "feed_scope_rows_refreshed": scope_rows,
                    }
            finally:
                await pool.close()

        with pipeline_log_context("prune_empty_storylines", run_id=run_uid):
            pipeline_logger.info("Starting prune_empty_storylines (run_id=%s)", run_uid)
            pout = asyncio.run(_prune_and_refresh())
            emit_pipeline_run_log(
                "prune_empty_storylines",
                run_id=run_uid,
                stats=pout,
                status="succeeded",
            )
        print(json.dumps(pout, default=str), flush=True)
        return 0

    if args.command == "regenerate-storylines":
        run_uid = str(uuid.uuid4())
        llm_cfg = StorylineLLMConfig(
            provider=args.provider,
            model=args.model,
            target_language=args.language,
            api_base=args.api_base,
            timeout_seconds=args.timeout,
            cpu_threads=args.threads,
            concurrency=args.concurrency,
            min_subevents_for_llm=args.min_subevents,
        )

        async def _refresh_feed_batch(
            conn: asyncpg.Connection, person_ids: list[Any]
        ) -> None:
            if person_ids:
                await precompute_person_feed_projections(conn, person_ids=person_ids)
            await precompute_person_feed_scope_rankings(
                conn, force_refresh_projections=False
            )

        with pipeline_log_context("regenerate_storylines", run_id=run_uid):
            pipeline_logger.info(
                "Starting regenerate_storylines (model=%s, min_subevents=%d, concurrency=%d)",
                args.model,
                args.min_subevents,
                args.concurrency,
            )
            rout = asyncio.run(
                regenerate_storyline_titles_llm_sql(
                    args.database_url,
                    llm_config=llm_cfg,
                    min_subevents=args.min_subevents,
                    limit=args.limit,
                    force=args.force,
                    concurrency=args.concurrency,
                    refresh_every=args.refresh_every,
                    on_batch_saved=_refresh_feed_batch,
                )
            )
            emit_pipeline_run_log(
                "regenerate_storylines",
                run_id=run_uid,
                stats=rout,
                status="succeeded",
            )
        print(json.dumps(rout, default=str), flush=True)
        return 0

    if args.command == "poland-history":
        run_uid = str(uuid.uuid4())
        mode, _fmt = resolve_storage_target(args.target, args.disk_format)
        target_db = mode in ("cockroach", "both")
        target_parquet = mode in ("disk", "both")
        src_list = [s.strip() for s in args.sources.split(",") if s.strip()]
        with pipeline_log_context("poland_history", run_id=run_uid):
            hstats = asyncio.run(
                run_poland_history_backfill(
                    start_year=args.start_year,
                    end_year=args.end_year,
                    data_dir=args.data_dir,
                    database_url=args.database_url if target_db else None,
                    sources=src_list,
                    gdelt_step_days=args.gdelt_step_days,
                    gdelt_min_mentions=args.gdelt_min_mentions,
                    gdelt_max_events_per_day=args.gdelt_max_events_per_day,
                    sejm_enrich_wikipedia=args.sejm_enrich_wikipedia,
                    target_db=target_db,
                    target_parquet=target_parquet,
                )
            )
            payload = {
                "start_year": hstats.start_year,
                "end_year": hstats.end_year,
                "sources_run": hstats.sources_run,
                "wiki_en_events": hstats.wiki_en_events,
                "wiki_pl_events": hstats.wiki_pl_events,
                "wiki_portal_events": hstats.wiki_portal_events,
                "sejm_terms_loaded": hstats.sejm_terms_loaded,
                "sejm_mps_loaded": hstats.sejm_mps_loaded,
                "gdelt1_days_processed": hstats.gdelt1_days_processed,
                "gdelt1_events_loaded": hstats.gdelt1_events_loaded,
                "total_entities_loaded": hstats.total_entities_loaded,
                "total_connections_loaded": hstats.total_connections_loaded,
                "total_sources_loaded": hstats.total_sources_loaded,
                "parquet_slices_written": hstats.parquet_slices_written,
                "duration_ms": hstats.duration_ms,
            }
            if target_db and not args.skip_precompute:
                p_stats = asyncio.run(
                    run_ingestion_precompute(
                        args.database_url,
                        drain_queue=True,
                        cluster_unembedded=False,
                        limit_event_projections=2500,
                        limit_person_projections=2500,
                        group_parent_events=True,
                        force_refresh_feed_scopes=True,
                        pipeline_name="poland_history_precompute",
                        record_run=False,
                    )
                )
                payload["precompute_person_projections"] = (
                    p_stats.person_projections_written
                )
                payload["precompute_event_projections"] = (
                    p_stats.event_projections_written
                )
                payload["precompute_feed_scope_rows"] = p_stats.feed_scope_rows_written
            emit_pipeline_run_log(
                "poland_history",
                run_id=run_uid,
                stats=payload,
                status="succeeded",
            )
        print(json.dumps(payload, default=str, ensure_ascii=False), flush=True)
        return 0

    if args.command == "run":
        if args.pipeline == "projections":
            out = asyncio.run(run_projections_pipeline(args.database_url))
        elif args.pipeline == "live-sync":
            out = asyncio.run(
                run_live_sync_pipeline(
                    database_url=args.database_url,
                    config_path=args.config,
                    data_dir=args.data_dir,
                    sinks=args.sinks,
                    auto_load=args.auto_load,
                )
            )
        elif args.pipeline == "graph-maintenance":
            out = asyncio.run(
                run_graph_maintenance_pipeline(
                    database_url=args.database_url,
                    stale_weights_hours=args.stale_weights_hours,
                    weight_batch_size=args.weight_batch_size,
                    dedup_max_merges=args.dedup_max_merges,
                    enrich_limit=args.enrich_limit,
                    dup_max_people=args.dup_max_people,
                    similarity_top_k=args.similarity_top_k,
                    similarity_min_score=args.similarity_min_score,
                )
            )
        else:
            out = asyncio.run(
                run_quality_backup_pipeline(
                    database_url=args.database_url,
                    data_dir=args.data_dir,
                    quality_min_score=args.quality_min_score,
                    prune_raw_days=args.prune_raw_days,
                    snapshot_format=args.snapshot_format,
                    snapshot_keep_latest=args.snapshot_keep_latest,
                    skip_snapshot=args.skip_snapshot,
                )
            )
        print(json.dumps(out, default=str, ensure_ascii=False), flush=True)
        if (
            args.pipeline == "quality-backup"
            and args.fail_on_error
            and (
                str(out.get("overall_status") or "") == "fail"
                or float(out.get("overall_score") or 0.0)
                < float(args.quality_min_score)
            )
        ):
            return 2
        return 0

    if args.command == "stage":

        async def _run_stage() -> dict[str, Any]:
            eng = create_pipeline_engine(args.database_url)
            try:
                async with create_pipeline_session_factory(eng)() as session:
                    return await run_batch_stage(
                        session,
                        args.stage_name,
                        stale_after_hours=args.stale_after_hours,
                        batch_size=args.batch_size,
                        max_merges=args.max_merges,
                        dry_run=args.dry_run,
                        limit=args.limit,
                    )
            finally:
                await eng.dispose()

        out = asyncio.run(_run_stage())
        print(json.dumps(out, default=str, ensure_ascii=False), flush=True)
        return 0

    if args.command == "inspect":
        _print_inspect(store, args.limit)
        return 0

    parser.print_help()
    return 1


if __name__ == "__main__":
    sys.exit(main())
