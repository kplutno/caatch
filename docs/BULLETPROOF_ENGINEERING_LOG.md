# Caatch Bulletproofing & Optimization Engineering Log (3 Research-Driven Rounds)

This document records the three iterative code-research, engineering, verification, and live-benchmarking rounds executed against the live **134,850-entity / 256,095-connection / 398,510-source** CockroachDB knowledge graph.

---

## Round 1 — Pipeline Bulletproofing & Database Resilience

### Code Research Findings
1. **Unretried CockroachDB `40001` (`SerializationError`)**: Concurrent 15-minute streaming CronJobs + nightly dedup/weight/enrichment pipelines caused `TransactionRetryWithProtoRefreshError` and `ReadWithinUncertaintyIntervalError` aborts.
2. **Duplicate Resurrection on Parquet Reload**: Deleting duplicate rows in `dedup_pipeline.py` did not record tombstones/redirects, so re-running `caatch-ingest load --full` or incremental backfill re-inserted previously merged UUIDs.
3. **Mega-Transaction Write Contention**: Bulk loading 550k rows in one `conn.transaction()` and updating 255k links in one commit held long CockroachDB write intents.
4. **Synchronous HTTP Idle Timeouts & No Audit Trail**: Heavy pipelines ran synchronously over HTTP with no persistent history of runs, durations, or failures.
5. **GDELT NER Junk Persons**: Phrases starting with articles (`"A Christmas Carol"`), digits, single words, or repeated tokens (`"A Boris A Boris"`) slipped through NER into `person`.

### Architectural Changes Implemented
- **Retry & Execution Audit Layer (`backend/app/services/db_resilience.py`, `backend/app/models/resilience.py`, migration `g4d9e178b3c6`)**:
  - `run_with_db_retry`: exponential backoff + jitter on SQLSTATE `40001` / `40P01` (applied to pipelines AND read paths in `_entity_crud.py` to prevent `ReadWithinUncertaintyIntervalError` 500s).
  - `pipeline_run` table + `record_pipeline_run`: persistent audit trail (`status`, `started_at`, `finished_at`, `duration_ms`, JSON `summary`, `error_message`), with MVCC transaction isolation before committing final status.
  - `POST /api/system/jobs/{pipeline_name}` (`202 Accepted` + pollable `GET /api/system/pipeline-runs/{run_id}`): non-blocking async execution for heavy pipelines.
- **Permanent Duplicate Suppression (`entity_alias`)**:
  - `dedup_pipeline.py` writes `EntityAlias(alias_id -> canonical_id)` (including transitive repointing) and commits every 50 clusters.
  - `ingestion/caatch_ingestion/loader.py` skips aliased entity IDs (`NOT EXISTS` on `entity_alias`), redirects incoming `connection` (`source_id`, `target_id`, dropping self-loops) and `source_reference` targets via `COALESCE(ea.canonical_id, ...)`, commits per 2,500-row UNNEST chunk, and retries chunks on `40001`.
- **Phase 0 NER Junk Purge**: Shared `is_junk_person_name()` helper in `dedup_pipeline.py` and hardened filter in `ingestion/caatch_ingestion/sources/gdelt.py`.
- **CronJob & Deploy Hardening**: Switched `deploy.sh` and `ingest-stream` `RECOMPUTE_SCORES_URL` to non-blocking incremental `/api/system/jobs/refresh_weights?stale_after_hours=6` (cutting deploy time from >5m to **23 seconds**).

### Verification
- `backend/tests/test_resilience.py` (3 tests) & `ingestion/tests/test_loader.py` (alias redirect test): all passing.

---

## Round 2 — Comprehensive Data Quality Evaluation & Golden-Link Verification

### Code Research Findings
- Auditing live CockroachDB revealed that key political leaders (Donald Tusk, Marco Rubio, Mark Rutte, Jarosław Kaczyński, Ursula von der Leyen, Donald Trump, Emmanuel Macron, Volodymyr Zelenskyy, Friedrich Merz, Karol Nawrocki, Andrzej Duda, Radosław Sikorski) were present, but subtle regressions existed with zero automated detection:
  - 44 disallowed `person -[MEMBER_OF]-> place` edges (Wikidata P463/P108 pointing to country entities)
  - 12 entities with `ended_at < occurred_at` and 1 connection with `end_time < start_time`
  - 22 leading-article GDELT person artifacts (`"A Baker Hughes"`, `"A Beit Yisrael"`)
  - 4,270 placeholder descriptions (`Public figure mentioned in...`)

### Architectural Changes Implemented
- **`backend/app/services/quality_pipeline.py`**: 13 weighted SQL-native checks (see [QUALITY_EVALUATION.md](file:///home/kpluciennik/caatch/docs/QUALITY_EVALUATION.md)) including 14 Golden-Link assertions, `ALLOWED_CONNECTIONS` compliance, NER hygiene, bio coverage, regional coverage, top-50 completeness, publication timestamp separation, provenance coverage, link weight freshness, duplicate rate, temporal validity, ingestion recency, and media diversity.
- **API, CLI & Nightly CronJob**: `POST /api/system/quality-check`, `GET /api/system/quality-reports`, `caatch-ingest quality-check --fail-on-error --min-score 75`, and K8s CronJob `caatch-quality-check` (`45 5 * * *`).
- **Live Remediation Verified**: Repaired the 44 schema edges (relabeled to `LOCATED_IN`), 13 inverted timestamps, and 22 leading-article junk persons.

### Live Quality Score Progression (134,850 Entities / 256,095 Connections)
- **Initial Live Run**: `89.84 / 100` (`8 PASS`, `3 WARN`, `2 FAIL`: `domain_schema_compliance`, `temporal_validity`)
- **Post-Remediation Live Run**: **`92.45 / 100` (`10 PASS`, `3 WARN`, `0 FAIL`)** — `golden_links = 100.0` (14/14), `domain_schema_compliance = 100.0` (0 violations), `ner_person_hygiene = 100.0` (0 junk), `temporal_validity = 100.0` (0 anomalies), `ingestion_recency = 100.0` (0.1h age).

---

## Round 3 — Big Backend & Database Performance Optimizations

### Code Research & `EXPLAIN ANALYZE` Findings
1. **`echo=True` + Per-Request `sessionmaker` + Default Pool (`backend/app/database.py`)**: Every request dumped full SQL & 200KB parameter arrays to stdout and rebuilt a session factory with default pooling.
2. **8,000+ Row Over-Fetching on `/` (`backend/app/api/_entity_crud.py`)**: `list_typed_entities` loaded ALL connections (`9,548` edges for Top-30 people; Donald Trump alone has `4,040`) and all `SourceReference` rows into Python just to display a small event preview.
3. **Full Table Scan of 134,375 Rows Caught by Live `EXPLAIN ANALYZE`**: Ordering by `relevance_score DESC, connection_count DESC, name ASC, id ASC` prevented CockroachDB from using `ix_entity_type_score`, forcing a 37 MiB full table scan (`169ms` KV time).
4. **4,939 Redundant `connection_pkey` Lookups Caught by `EXPLAIN ANALYZE`**: Filtering `label = 'ATTENDED'` caused CockroachDB to pick `ix_connection_source_target_label` (which lacked `freshness` and `weight`).

### Architectural Changes Implemented
- **Engine & Pooling (`backend/app/database.py`)**: `SQL_ECHO` defaults to `false`, module-level `async_session_factory`, async pool (`pool_size=15`, `max_overflow=25`, `pool_pre_ping=True`, `pool_recycle=1800`).
- **Covering Indexes (migrations `g4d9e178b3c6` & `i6f1a390d5e8`)**: `ix_entity_type_score`, `ix_entity_type_country_score_cc`, `ix_connection_src_label_fresh`, `ix_connection_src_fresh_weight`, `ix_connection_dst_fresh_weight`, `ix_source_target_name`.
- **SQL-Native Windowed Top-K & Index-Only `ATTENDED` Fast Path (`_entity_crud.py`)**: All-`DESC` relevance ordering matching reverse index scan, `ROW_NUMBER() OVER (PARTITION BY source_id ORDER BY freshness DESC, weight DESC, id ASC)` on `ATTENDED` before joining `Entity`, optional `include_breakdown=false` and `source_name=wikipedia` pushdown.
- **Bounded TTL Count Cache (`backend/app/services/cache.py`)**: 30s LRU+TTL cache for filtered `COUNT(*)` totals, invalidated on every write/delete/pipeline.
- **HTTP GZip Compression (`backend/app/main.py`)**: `GZipMiddleware(minimum_size=1024)` cutting JSON wire payloads by **92–95%**.
- **Media Quality/Leaning & Simplified UI**: Added 57-outlet `media_outlet` registry (6,225 publications rated) with reliability + cross-spectrum corroboration weighting, `/admin` Observability & HITL Console, and simplified `/` feed (birthday, description, vertical list of <= 3 past events).

### Live Before vs. After Latency Benchmarks (134k Entities / 256k Links)

| Endpoint | Before (Median) | After (Warm Median) | Speedup | Payload Before → After (Wire GZip) |
| :--- | :---: | :---: | :---: | :---: |
| **Feed World** (`/` 30 people) | `886.2 ms` | **`116.7 ms`** | **7.6× faster** | `311.4 KB` → **`16.5 KB`** (-94.7%) |
| **Feed US** (30 people) | `996.8 ms` | **`101.5 ms`** | **9.8× faster** | `308.1 KB` → **`16.2 KB`** (-94.7%) |
| **Feed Poland** (30 people) | `120.8 ms` | **`49.5 ms`** | **2.4× faster** | `96.4 KB` → **`7.1 KB`** (-92.6%) |
| **Feed Europe** (30 people) | `560.6 ms` | **`319.1 ms`** | **1.8× faster** | `216.6 KB` → **`16.4 KB`** (-92.4%) |
| **Person Detail** (top person) | `7.7 ms` | **`8.5 ms`** | ~1.0× | `2.1 KB` → **`1.0 KB`** (-52.4%) |

*(See [DATABASE_AND_BACKEND_OPTIMIZATION.md](file:///home/kpluciennik/caatch/docs/DATABASE_AND_BACKEND_OPTIMIZATION.md) for SQL plans and next-tier scale-out recommendations for 1M+ entities.)*
