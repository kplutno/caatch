# Database & Backend Performance Optimization Guide

This guide documents the database indexing, SQL query rewrites, connection pooling, caching, and compression optimizations implemented in Round 3 — backed by live CockroachDB `EXPLAIN ANALYZE` plans and benchmarks at **134,850 entities / 256,095 connections / 398,510 sources**.

---

## 1. Bottlenecks Diagnosed via Code Research & `EXPLAIN ANALYZE`

1. **`echo=True` & Per-Request `sessionmaker` (`backend/app/database.py`)**: Every HTTP request logged full SQL statements + parameter arrays to stdout and constructed a new `sessionmaker` with SQLAlchemy's default pool (`pool_size=5`, no `pool_pre_ping`, no `pool_recycle`).
2. **Full Table Scan on `entity` (`134,375 rows / 37 MiB / 169 ms KV`)**: `ORDER BY relevance_score DESC, connection_count DESC, name ASC, id ASC` mixed `DESC` and `ASC` with an unindexed `name` column, forcing CockroachDB to scan `entity@entity_pkey` and run an in-memory Top-K sort.
3. **Top-30 People Connection Explosion (`9,548 edges`)**: `list_typed_entities` ran `SELECT * FROM connection WHERE source_id IN (...) OR target_id IN (...)` and hydrated ~6,000 counterpart `Entity` rows into Python just to display a small event preview.
4. **4,939 Redundant Primary-Key Lookups on `connection`**: Even after introducing SQL windowing, filtering `label = 'ATTENDED'` caused CockroachDB to scan `ix_connection_source_target_label` (which didn't include `freshness` or `weight`) and perform 4,939 `connection@connection_pkey` lookups.
5. **Uncompressed 311 KB JSON Payloads**: Returning full multi-source provenance lists without GZip compression wasted ~300 KB per page load.

---

## 2. Optimizations Shipped

### A. Async Engine & Pool Tuning (`backend/app/database.py`)
- Disabled SQL echoing by default (`SQL_ECHO=false`, opt-in via env var).
- Hoisted `async_session_factory = async_sessionmaker(engine, class_=AsyncSession, expire_on_commit=False)` to module level.
- Configured CockroachDB/PostgreSQL pool: `pool_size=15`, `max_overflow=25`, `pool_pre_ping=True`, `pool_recycle=1800`.

### B. Covering Indexes (Migrations `g4d9e178b3c6`, `h5e0f289c4d7`, `i6f1a390d5e8`)
| Index Name | Table | Columns | Query Pattern Accelerated |
| :--- | :--- | :--- | :--- |
| `ix_entity_type_score` | `entity` | `(type, relevance_score, connection_count, id)` | Reverse index scan for unfiltered World feed (`ORDER BY relevance_score DESC, connection_count DESC, id DESC`) |
| `ix_entity_type_country_score_cc` | `entity` | `(type, country_code, relevance_score, connection_count, id)` | Reverse index scan for US / Poland / Europe scoped feeds |
| `ix_connection_src_label_fresh` | `connection` | `(source_id, label, freshness, weight, target_id)` | **Zero-PK-lookup** index-only windowed Top-K for `person -[ATTENDED]-> event` |
| `ix_connection_src_fresh_weight` | `connection` | `(source_id, freshness, weight, target_id)` | Outgoing freshness/weight scans |
| `ix_connection_dst_fresh_weight` | `connection` | `(target_id, freshness, weight, source_id)` | Incoming freshness/weight scans |
| `ix_source_target_name` | `source_reference` | `(target_id, target_type, source_name)` | Fast `source_name=wikipedia` pushdown |
| `ix_entity_media_leaning` | `entity` | `(type, media_leaning)` | Fast media spectrum aggregation in `/admin` & quality checks |

### C. SQL Window Function & Index-Only `ATTENDED` Fast Path (`backend/app/api/_entity_crud.py`)
- Changed `relevance` sort to all-`DESC` `(relevance_score DESC, connection_count DESC, id DESC)` so CockroachDB reads 30 index keys instead of 134,375 rows.
- For `entity_type == person` and `connection_entity_type == event`, uses an index-only window query strictly on outgoing `ATTENDED` edges (`ROW_NUMBER() OVER (PARTITION BY source_id ORDER BY freshness DESC, weight DESC, id ASC) <= max_connections + 5`) **before** joining `entity` (hydrating ~90 rows instead of 9,548!).
- Added `include_breakdown=false` (used by the simplified `/` feed) and `source_name=wikipedia` SQL pushdown.
- Wrapped read paths in `run_with_db_retry` (3 attempts, 50ms base) so CockroachDB `40001` (`ReadWithinUncertaintyIntervalError`) during background pipeline writes never leaks HTTP 500s to users.

### D. Bounded TTL Count Cache (`backend/app/services/cache.py`) & GZip (`backend/app/main.py`)
- `entity_count_cache` (2,048 entries, 30s TTL) and `connection_count_cache` (4,096 entries, 30s TTL) eliminate redundant `COUNT(*)` scans across pagination and repeat filter clicks; invalidated automatically on all writes, deletes, and mutating pipelines.
- `GZipMiddleware(minimum_size=1024)` compresses JSON responses > 1 KB by **92–95%**.

### E. Chunked Write Transactions (`weight_pipeline.py` & `loader.py`)
- `loader.py` commits every 2,500-row UNNEST batch atomically with `40001` retry.
- `weight_pipeline.py` commits every 2 connection batches (10k links) and every 5k-entity rollup chunk so concurrent readers are never blocked.

---

## 3. Verified Live Benchmarks (134,850 Entities / 256,095 Links)

| Endpoint | Before Median | After Warm Median | Speedup | Wire Size Before → After |
| :--- | :---: | :---: | :---: | :---: |
| **Feed World** (`/` 30 people) | `886.2 ms` | **`116.7 ms`** | **7.6×** | `311.4 KB` → **`16.5 KB`** (-94.7%) |
| **Feed US** (30 people) | `996.8 ms` | **`101.5 ms`** | **9.8×** | `308.1 KB` → **`16.2 KB`** (-94.7%) |
| **Feed Poland** (30 people) | `120.8 ms` | **`49.5 ms`** | **2.4×** | `96.4 KB` → **`7.1 KB`** (-92.6%) |
| **Feed Europe** (30 people) | `560.6 ms` | **`319.1 ms`** | **1.8×** | `216.6 KB` → **`16.4 KB`** (-92.4%) |
| **Person Detail** (top person) | `7.7 ms` | **`8.5 ms`** | ~1.0× | `2.1 KB` → **`1.0 KB`** (-52.4%) |

---

## 4. Phase 2 Optimizations (3 Additional Rounds — Migration `k8b3c512f7a0`)

### Round 1 — Why Person Detail Events Were Slow & Schema Denormalization
When opening a supernode Person Detail page (`/person?id=...`, e.g., Donald Trump with 4,040+ edges), `GET /api/persons/{id}/connections?entity_type=event&page=1&page_size=15` took **940–1,115 ms** because `connection` did not store `source_type`, `target_type`, or `effective_at`. Filtering by tab (`entity_type=event`) and sorting by recency forced CockroachDB to join **all 4,040 edges to `entity@entity_pkey`** before applying `LIMIT 15`.

- **Schema & Covering Indexes (`k8b3c512f7a0_connection_denorm_fast_detail.py`)**:
  - Added denormalized `source_type`, `target_type`, and `effective_at` to `connection` (maintained automatically on API creation, `weight_pipeline.py`, and `loader.py` bulk loads).
  - Created covering indexes `ix_conn_src_fast (source_id, target_type, weight, freshness, effective_at, id)` and `ix_conn_dst_fast (target_id, source_type, weight, freshness, effective_at, id)`.
- **`EXPLAIN ANALYZE` Iteration & Zero-Join Rewrite (`backend/app/api/_entity_crud.py`)**:
  - Replaced the initial `OR` null-check (`274 ms`, 8,540 KV rows) with two index-only NULL span lookups on `ix_conn_src_fast` / `ix_conn_dst_fast` (**4 ms**, 0 KV rows).
  - Selected strictly index-covered columns `(id, weight, freshness, effective_at)` for sorting & `LIMIT 15` (**4 ms SQL execution**, zero PK joins), hydrating only the 15 winning rows.

### Round 2 — Admin & HITL Snapshot Cache + Inverted Prefix RSS Matcher
- Added bounded 30s `admin_dashboard_cache` in `backend/app/services/cache.py` for `/api/admin/overview` and `/api/admin/hitl-queue`, invalidated automatically on every moderator edit, delete, media update, or pipeline run.
- Rewrote `ingestion/caatch_ingestion/publications.py` entity matching with an inverted 4-character prefix bucket index + Polish/Slavic inflection stemming, matching all 22 RSS feeds against 134,843 entities in **4.34 seconds**.

### Round 3 — Index-Only `connection_breakdown` Grouping
- Upgraded the optional `connection_breakdown` SQL `GROUP BY` in `backend/app/api/_entity_crud.py` to aggregate `source_type`/`target_type` directly from `ix_conn_src_fast`/`ix_conn_dst_fast` instead of joining 15,000+ rows to `entity`, cutting `include_breakdown=true` World Feed latency from **691 ms → 138 ms (5.0× faster)**.

### Verified Live Benchmarks (140,215 Entities / 276,244 Links — Revision 28)

| Endpoint | Before | After (Idle / Warm) | Speedup |
| :--- | :---: | :---: | :---: |
| **Person Detail — Events p1** (4,040-edge supernode) | `1,115 ms` | **`32.8 ms`** (53 ms under load) | **34.0×** |
| **Person Detail — Organizations p1** (supernode) | `997 ms` | **`23.0 ms`** (39 ms under load) | **43.4×** |
| **Person Detail — All Connections p1** (supernode) | `940 ms` | **`34.6 ms`** (52 ms under load) | **27.2×** |
| **Feed World** (`include_breakdown=false`) | `886 ms` | **`90.4 ms`** | **9.8×** |
| **Feed World** (`include_breakdown=true`) | `691 ms` | **`138.1 ms`** | **5.0×** |
| **Feed US** (`include_breakdown=false`) | `997 ms` | **`80.0 ms`** | **12.5×** |
| **Feed Poland** (`include_breakdown=false`) | `121 ms` | **`34.6 ms`** | **3.5×** |
| **Admin Overview** (30s cache) | `2,805–3,385 ms` | **`6.5–8.2 ms`** | **342×–520×** |
| **Admin HITL Queue** (30s cache) | `8,701 ms` | **`4.9 ms`** | **1,760×** |

---

## 5. Next-Tier Optimizations for 1M+ Entities (Roadmap)
1. **Redis Shared Cache + Read-Only Follower Reads (`AS OF SYSTEM TIME follower_read_timestamp()`)**: For multi-replica production deployments, move `TTLCache` to Redis and run read-only `/api/admin/overview` & `/api/system/quality-check` queries with CockroachDB bounded-staleness follower reads (`AS OF SYSTEM TIME '-5s'`), eliminating MVCC contention completely.
2. **Pre-Computed Materialized Admin Summary Table**: Persist periodic quality & graph counts in a single-row summary table updated by the nightly CronJob so even cold `/api/admin/overview` hits return in `< 15 ms`.
