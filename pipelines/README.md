# Caatch Ingestion Pipeline

Scalable Python + **Polars** + **Hive-Partitioned Parquet** data ingestion pipeline for loading historical political events, people, places, organizations, typed connections, and multi-source provenance links onto local disk—and bulk-loading them into Caatch's database.

## Architecture (Partitioned Local Medallion Layout)

All data is written under `data/` (configurable via `--data-dir`):

```text
data/
├── raw/wikidata/<timestamp>/                                       # Immutable upstream payloads (JSONL.gz)
├── processed/                                                      # Append-only Zstd Hive-partitioned Parquet
│   ├── entities/entity_type=<type>/ingest_date=<YYYY-MM-DD>/part-*.parquet
│   ├── connections/ingest_date=<YYYY-MM-DD>/part-*.parquet
│   └── sources/ingest_date=<YYYY-MM-DD>/part-*.parquet
└── state/
    └── catalog.parquet                                             # Revision & hash catalog for incremental refreshes
```

### Scalability & Incremental Highlights
- **Smart incremental ingestion (default)**: `caatch-pipelines ingest` checks `data/state/catalog.parquet` and `data/state/sync_state.json` watermarks (`schema:dateModified` for SPARQL) so already-ingested entities and neighbors are skipped instead of re-fetching full history. Pass `--check-updates` to revision-check cached seeds, or `--full` for a full re-fetch.
- **TTL-aware refresh**: `caatch-pipelines refresh --stale-after-days 30` skips recently verified entities and only checks/fetches items whose upstream Wikidata revision changed.
- **Append-only $O(\text{daily batch})$ writes**: Daily ingests and incremental refreshes write new `part-*.parquet` files under `ingest_date=YYYY-MM-DD/` without rewriting historical partitions.
- **Polars `LazyFrame` + partition pruning**: `scan_entities()`, `scan_connections()`, and `scan_sources()` scan Hive partitions lazily, deduplicate by latest `updated_at`, and filter tombstones without loading unneeded partitions.
- **Periodic compaction (`caatch-pipelines compact`)**: Deduplicates and merges partition parts into single Zstd Parquet files.
- **High-throughput incremental DB loader (`caatch-pipelines load`)**: Uses single-round-trip `asyncpg` `UNNEST` array upserts (`INSERT ... ON CONFLICT (id) DO UPDATE ... WHERE origin != 'manual'`) with per-DB load watermarks so only newly updated Parquet rows are pushed. In `dev`, `./deploy.sh dev` automatically loads local Parquet data; in `staging` and `prod`, run `caatch-pipelines load` manually.

## Usage

```bash
cd ingestion
poetry install

# 1. Run smart incremental ingestion into Hive-partitioned Parquet (skips cached QIDs)
poetry run caatch-pipelines ingest

# 2. Inspect generated Parquet tables & partition counts lazily with Polars
poetry run caatch-pipelines inspect

# 3. Incrementally refresh only entities older than 30 days whose Wikidata revision changed
poetry run caatch-pipelines refresh --stale-after-days 30

# 4. Compact accumulated delta part files
poetry run caatch-pipelines compact

# 5. Incrementally bulk-load Parquet deltas into CockroachDB / PostgreSQL / SQLite
poetry run caatch-pipelines load --database-url cockroachdb+asyncpg://root@localhost:26257/caatch
# Use --full to reload all Parquet rows, or --clear to wipe existing DB rows first
```

## Development Checks

```bash
cd ingestion
poetry run ruff check .
poetry run ruff format --check .
poetry run mypy .
poetry run pytest tests/ -v
```
