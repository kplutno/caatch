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

### Scalability Highlights
- **Append-only $O(\text{daily batch})$ writes**: Daily ingests and incremental refreshes write new `part-*.parquet` files under `ingest_date=YYYY-MM-DD/` without rewriting historical partitions.
- **Polars `LazyFrame` + partition pruning**: `scan_entities()`, `scan_connections()`, and `scan_sources()` scan Hive partitions lazily, deduplicate by latest `updated_at`, and filter tombstones without loading unneeded partitions.
- **Dictionary-encoded `pl.Enum` / `pl.Categorical` columns** + `occurred_at` temporal fields.
- **Periodic compaction (`caatch-ingest compact`)**: Deduplicates and merges partition parts into single Zstd Parquet files.
- **High-throughput bulk DB loader (`caatch-ingest load`)**: Uses `asyncpg` binary `COPY` into temporary staging tables + set-based `INSERT ... ON CONFLICT (id) DO UPDATE ... WHERE origin != 'manual'` (preserving user UI edits).

## Usage

```bash
cd ingestion
poetry install

# 1. Run ingestion into Hive-partitioned Parquet
poetry run caatch-ingest ingest

# 2. Inspect generated Parquet tables & partition counts lazily with Polars
poetry run caatch-ingest inspect

# 3. Incrementally refresh only entities whose Wikidata revision changed
poetry run caatch-ingest refresh

# 4. Compact accumulated delta part files
poetry run caatch-ingest compact

# 5. Bulk-load Parquet into CockroachDB / PostgreSQL / SQLite
poetry run caatch-ingest load --database-url cockroachdb+asyncpg://root@localhost:26257/caatch
```

## Development Checks

```bash
cd ingestion
poetry run ruff check .
poetry run ruff format --check .
poetry run mypy .
poetry run pytest tests/ -v
```
