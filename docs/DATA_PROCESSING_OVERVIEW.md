# Caatch Data Processing, Link Generation & Hardening Guide

This document is the complete technical overview of how Caatch ingests, normalizes, links, deduplicates, weights, enriches, and serves political & public-affairs graph data — followed by a **concrete engineering audit of every edge case to make the pipeline bulletproof**.

---

## 1. End-to-End Architecture (Medallion Lakehouse → Graph DB → API)

```
External Sources
  ├─ Wikidata SPARQL + wbgetentities (events, EU/PL/NATO/US leaders, 2-hop orgs/places)
  ├─ Wikipedia Action API (lead biographies, revision permalinks, wikibase_item QIDs)
  ├─ Wikipedia Current Events Portal (365 daily curated geopolitical event pages)
  ├─ Official Sejm RP Open Data API (499 Polish MPs, clubs, 40 committees, sittings)
  ├─ GDELT 2.0 15-min Events + GKG (breaking news, V2Persons, V2Organizations, V2Locations)
  └─ Quality RSS/Atom Feeds (Notes from Poland, TVN24, Politico EU, Euractiv, EP, Council, EC, BBC, Euronews)
        │
        ▼
  [BRONZE] Raw Immutable Snapshots (data/raw/<source>/<run_id>/*.jsonl.gz)
        │  Offline re-transformable via `caatch-ingest transform`
        ▼
  [SILVER / GOLD] Hive-Partitioned Polars Parquet (data/processed/)
        ├─ entities/entity_type=<type>/ingest_date=<YYYY-MM-DD>/part-*.parquet
        ├─ connections/ingest_date=<YYYY-MM-DD>/part-*.parquet
        ├─ sources/ingest_date=<YYYY-MM-DD>/part-*.parquet
        └─ state/catalog.parquet + state/sync_state.json (watermarks + pending_backfills)
        │
        ▼  Bulk UNNEST Array UPSERT (`loader.py`, dev auto-load / staging+prod manual)
  [SERVING DB] CockroachDB (entity, connection, source_reference, entity_vector, entity_similarity)
        │
        ▼  Post-Load Analytical Pipelines (FastAPI /api/system/* & K8s CronJobs)
        ├─ 1. promote-publications  (promote news SourceReferences → Publication + MENTIONS)
        ├─ 2. deduplicate           (Phase 0 NER repair + multi-type Union-Find context merge)
        ├─ 3. enrich-descriptions   (Wikipedia bios + Wikidata org/place/birth hydration)
        ├─ 4. refresh-weights       (e^(x/24+2)-1 freshness curve + provenance confidence → relevance_score)
        └─ 5. compute-similarities  (128-dim hybrid people vectors + inverted-index Top-K)
```

---

## 2. Deterministic Identity & Idempotency (`ingestion/caatch_ingestion/ids.py`)

Every row gets a **deterministic UUIDv5** so re-running ingestion, replaying backfills, or merging parallel streams is **100% idempotent**:

| Table | UUIDv5 Formula | Guarantee |
|---|---|---|
| **Entity** | `uuid5(NAMESPACE, f"{source_prefix}:{external_key}")` | Same Wikidata QID (`Q44761`), canonical URL (`publication:<url>`), Sejm MP (`sejm_mp:term10:mp:401`), or GDELT cluster always resolves to the same UUID. |
| **Connection** | `uuid5(NAMESPACE, f"{source_id}:{target_id}:{label}:{start_time}:{end_time}")` | Temporal edges (e.g. separate terms of `MEMBER_OF`) stay distinct while identical edges collapse cleanly. |
| **SourceReference** | `uuid5(NAMESPACE, f"{target_type}:{target_id}:{source_name}:{url}")` | Same citation URL never duplicates; re-ingestion preserves original `fetched_at` and records `source_updated_at`. |

**Manual Edit Protection (`origin` column):**
- All ingested rows carry `origin = 'ingested'`; rows edited via API carry `origin = 'manual'`.
- Bulk loaders execute `ON CONFLICT (id) DO UPDATE ... WHERE entity.origin != 'manual'` so automated ingestion **never overwrites human curation**.

**Separate Temporal Semantics:**
- `entity.occurred_at` / `ended_at` → when an **Event** happened (or a **Person's** lifespan).
- `entity.published_at` / `source_reference.published_at` → when an **Article / Publication / Source** was created/written (GDELT `DATEADDED`, RSS `<pubDate>`, Atom `<published>`, Wikidata `P577`), strictly separate from event dates (`SQLDATE`).
- `entity.source_updated_at` / `source_reference.source_updated_at` → when a source was updated upstream (Atom `<updated>`, Wikidata `modified`) or re-ingested after initial `fetched_at`.

---

## 3. Domain Schema & Link Generation Rules

### Allowed Graph Schema (`ALLOWED_CONNECTIONS`)
Every connection is validated identically in both Polars (`schemas.py`) and FastAPI (`models/connection.py`):

| Source Type | Label | Allowed Target Types | Temporal (`start_time`/`end_time`)? |
|---|---|---|---|
| `person` | `ATTENDED` | `event` | No (uses event `occurred_at`/`ended_at`) |
| `person` | `MEMBER_OF` | `organization` | **Yes** (ongoing if `start_time` set, `end_time` null & both active) |
| `person` | `LOCATED_IN` | `place` | No |
| `event` | `LOCATED_IN` | `place` | No |
| `organization` | `LOCATED_IN` | `place` | No |
| `place` | `LOCATED_IN` | `place` | No (city → region → country) |
| `publication` | `MENTIONS` | `event`, `person`, `organization`, `place` | No (uses `publication.published_at`) |
| `publication` | `LOCATED_IN` | `place` | No |

### How Links Are Generated Across Sources

1. **Cross-Source Entity Resolution (`known_by_name` index)**:
   - Before transforming GDELT, Sejm RP, RSS, or Wikipedia Current Events batches, the pipeline loads `(entity_type, normalize_entity_name(name)) → canonical_uuid` from Parquet (and from CockroachDB when `--auto-load` is enabled), prioritizing canonical Wikidata `Q*` entities.
   - `normalize_entity_name` performs Unicode NFKD diacritic folding (`Radosław` → `radoslaw`), lowercase, and punctuation stripping.
   - If `"Donald Tusk"` already exists as `Q44761`, Sejm RP, GDELT, RSS, and Wikipedia Portal all attach their edges directly to `Q44761` instead of creating duplicate people.

2. **Wikidata Transform (`transform.py`)**:
   - Maps structured claims via `RELATION_MAPPINGS`:
     - `P710` (participant, reverse), `P1891` (signatory, reverse), `P1344` (participant in, forward) → `ATTENDED`
     - `P463` (member of), `P102` (political party), `P108` (employer/institution) → `MEMBER_OF` (with `P580`/`P582` qualifiers)
     - `P276` (location), `P159` (HQ), `P17` (country), `P131` (admin area), `P27` (citizenship), `P551` (residence), `P19` (birthplace) → `LOCATED_IN`
   - Propagates structured geo fields (`country_code`, `region`, `city`, `lat/lon`) in 2 passes (`Place→Place`, then `Place→Event/Org/Person`).
   - Attaches both `wikidata` claim provenance and external `wikidata_reference` URLs (`P854`/`P1476`/`P577`).

3. **GDELT 2.0 Events + GKG (`sources/gdelt.py`)**:
   - Filters export slices in Polars by `min_mentions`, `source_url`, and `ResolvedFilter` (`FIPS` / `ISO-3` / region / city).
   - Clusters identical headlines on the same `(day, country_code)` into one `Event` (`gdelt_event:*`).
   - **NER False-Positive Defense**: cross-checks GKG `V2Persons` against `V2Locations` (col 10), `ActionGeo`, `V2Organizations`, known `place`/`organization` catalog names, 141 country names, and `_NON_PERSON_KEYWORDS` (preventing cities/landmarks like `"Los Angeles"` or `"Atlantic Ocean"` from becoming people).
   - Creates `Event —LOCATED_IN→ Place`, `Person —ATTENDED→ Event`, and via `PublicationEngine` creates `Publication —MENTIONS→ Event/Person/Organization`.

4. **Sejm RP Open Data (`sources/sejm.py`)**:
   - Links every active Polish MP to `Sejm of the Republic of Poland` (`MEMBER_OF`), their Parliamentary Club (`MEMBER_OF` with `joinDate`), all Parliamentary Committees (`MEMBER_OF` with `joinDate`), their electoral constituency (`LOCATED_IN`), and recent plenary sittings (`ATTENDED`).

5. **Publication Engine & RSS/Atom (`publications.py`, `publication_engine.py`)**:
   - Canonicalizes URLs (strips `www.`, trailing slashes, fragments, and 20+ tracking params `utm_*`, `fbclid`, `gclid`, etc.) and maps domains to clean publisher names (`Reuters`, `Politico Europe`, `Notes from Poland`, `Council of the EU`, etc.).
   - Matches diacritic-folded multi-word entity names in RSS titles/descriptions to emit `Publication —MENTIONS→ Person/Org/Event`.

6. **Post-Load Wikipedia + Wikidata Hydration (`enrichment_pipeline.py`)**:
   - Resolves GDELT people/orgs via MediaWiki Action API (`20 titles/req`) to fetch real 3-sentence Wikipedia biographies + revision permalinks + `wikibase_item` QID.
   - For any GDELT person resolved to a Wikidata QID (e.g. `Marco Rubio → Q324546`), batch-fetches Wikidata claims (`50 QIDs/req`) to hydrate missing `MEMBER_OF` organizations (`P102`/`P463`/`P108`), `LOCATED_IN` places (`P27`/`P19`/`P551`), and birth/death dates (`P569`/`P570`).

---

## 4. Freshness Curve, Link Weights & Dynamic Feed Ranking (`freshness.py`, `weight_pipeline.py`)

### Hour-Based Inverse Exponential Decay
For elapsed hours $x = \max(0, (\text{now} - \text{effective\_at}) / 3600)$:

$$\text{decay}(x) = \frac{e^{\text{shift}} - 1}{e^{(x / S) + \text{shift}} - 1}, \qquad \text{freshness}(x) = f_{\min} + (1 - f_{\min}) \cdot \text{decay}(x)$$

With `shift = 2.0`:
- At $x = 0\text{h}$ (today): `freshness = 1.0`
- At $x = 24\text{h}$ (with $S = 24\text{h}$ for events & publications): `freshness ≈ 0.368`
- At $x = 72\text{h}$: `freshness ≈ 0.095` → asymptotically approaches `min_freshness` (`0.05`).

### Per-`(source_type, label, target_type)` Weighting Policies

| Edge Type | `base_weight` | Decay Scale $S$ | Effective Time Rule |
|---|---|---|---|
| `person —ATTENDED→ event` | `1.50` | `24h` | `event.ended_at \|\| event.occurred_at` |
| `person —MEMBER_OF→ org` | `1.25` | `365d` | Ongoing (`freshness = 1.0`) if `start_time` set & no `end_time` & both active; else `end_time` |
| `person —LOCATED_IN→ place` | `0.75` | `730d` | `end_time` or ongoing residence |
| `publication —MENTIONS→ event` | `1.10` | `24h` | `publication.published_at \|\| event.occurred_at` |
| `publication —MENTIONS→ person` | `0.90` | `24h` | `publication.published_at` |
| `event —LOCATED_IN→ place` | `1.00` | `24h` | `event.ended_at \|\| event.occurred_at` |

### Provenance Confidence Boost & Entity Rollup
$$\text{weight} = \text{base\_weight} \times \text{freshness} \times \min\bigl(1.25,\; 1 + 0.08 \ln(1 + \text{source\_count})\bigr)$$

- Persisted in batched `UNNEST` updates (`batch_size=5000`) on `connection.freshness` / `connection.weight`, then rolled up to `entity.connection_count` and `entity.relevance_score = SUM(weight)` across all attached links.
- **Dynamic First-Page Events**: on `/`, people with fresh events (`freshness >= 0.15`) display up to **10** freshest events; rarely-mentioned or historical figures display only **1–2**.

---

## 5. Multi-Type Deduplication & People Similarity

### Smart Context-Aware Deduplication (`dedup_pipeline.py`)
1. **Phase 0 (NER Misclassification Repair)**: Detects `gdelt_person:*` rows matching canonical `place` or `organization` names (e.g. `Los Angeles`, `Atlantic Ocean`), rewrites `Person —ATTENDED→ Event` into `Event —LOCATED_IN→ Place`, relinks sources, and deletes the bogus person.
2. **$O(N)$ Candidate Blocking** (avoids $O(N^2)$ comparisons):
   - `person`: `exact:<norm>`, `last_fi:<last4>:<first3>`
   - `place`: `exact:<norm>`, `place_cc:<cc>:<norm5>`, `place_tok:<cc>:<tok5>`, overlapping coordinate grids (`grid_r`, `grid_f`)
   - `event`: 3-day sliding window `ev_day:<day±1>:<cc>`, `ev_yr:<year>:<anchor>`, `ev_pair:<year>:<tok1>:<tok2>`
   - `organization`: `exact:<norm>` (with alias & legal suffix stripping: `EU`→`european union`, `Corp.`/`Inc.` stripped), `org:<tok6>:<cc>`, `org_fl`, `org_acr` (acronym blocking)
   - `publication`: `pub_url:<canonical_url>`, `pub_out:<publisher>:<day±1>`
3. **Multi-Signal Scoring + Strict Safety Vetoes**:
   - Combines name similarity (`SequenceMatcher` + token-subset + surname-prefix truncation check), Jaccard graph-neighbor overlap, description similarity, and geo proximity.
   - **Hard Vetoes**: different birth years (> 2 yrs apart → protects `George H. W. Bush` vs `George W. Bush`), different Wikidata QIDs, places in different countries or > 40 km apart, events > 7 days apart (protects annual summits), publications from different outlets with different URLs.
4. **Union-Find Clustering & Winner Selection**:
   - Canonical winner ranked by `(manual, has_wikidata_qid, field_richness, connection_count, desc_len)`.
   - COALESCE-merges missing metadata, relinks all `connection` & `source_reference` rows (deduplicating colliding edges), deletes losers, and refreshes weights.

### Hybrid 128-Dim People Vectors & Top-K Similarity (`similarity_pipeline.py`)
- Builds L2-normalized 128-dim signed-hashing vectors per person combining 3 channels: **Graph Neighbors (60%)** + **Bio/Text TF-IDF (25%)** + **Geo & Era (15%)**, stored in `entity_vector`.
- Exact Top-K candidate scoring via inverted neighbor index (shared events, orgs, places) persisted in `entity_similarity` with human-readable `reasons`, served at `GET /api/persons/{id}/similar`.

---

## 6. Hardening Audit: Making the Pipeline Truly Bulletproof

Here are the **7 real weaknesses we observed in live runs** and the concrete engineering upgrades to eliminate each one:

| # | Current Weakness / Observed Failure | Concrete Bulletproof Fix | Priority |
|---|---|---|---|
| **1** | **GDELT NER still leaks non-person phrases** (e.g. `"A Christmas Carol"`, `"A Santa Claus"`, `"Local News"`, `"Breaking News"`) when a phrase isn't in `V2Locations`/`V2Organizations`. | Add a lightweight **person-name validator** (reject leading articles `A`/`An`/`The`, digits, media/holiday/product phrases, require ≥ 2 capitalized tokens, OR require Wikidata `P31=Q5` human verification before promoting GDELT-only persons to the main People feed). | **P0** |
| **2** | **CockroachDB `SerializationError` (`RETRY_SERIALIZABLE`) under concurrent CronJobs** (e.g. `caatch-ingest-stream` writing while `deduplicate` or `enrich-descriptions` commits). | Add a shared **`run_with_cockroach_retry(session, fn, max_retries=5)`** helper with exponential backoff + jitter on `SerializationError` / `40001` across ALL backend pipeline endpoints AND acquire a Postgres/CockroachDB **advisory lock** (or single-row job lease table `pipeline_lock`) so mutating pipelines (`dedup`, `weights`, `enrich`, `load`) never race each other. | **P0** |
| **3** | **Parquet ↔ CockroachDB Drift After Deduplication**: When `deduplicate` merges/deletes entity `B → A` in CockroachDB, local Parquet still holds `B`. A future `--full` load re-inserts `B` until the next `dedup` run! | Persist an **`entity_alias(alias_id → canonical_id)` redirect table** in CockroachDB. During bulk load (`loader.py`), rewrite incoming `entity.id` / `connection.source_id` / `connection.target_id` through `entity_alias` (or skip aliased loser IDs) so deleted duplicates can **never resurrect**. | **P0** |
| **4** | **GDELT Publication Noise**: Low-mention GDELT slices occasionally pick up local radio stations or classifieds (`"WCSM Radio"`, `"For Sale New Apple iPhone"`). | Add a **domain blocklist / political-relevance CAMEO filter** + minimum editorial domain quality check (or require either an allowlisted newsroom OR `num_mentions >= 4` + non-commercial URL path) in `gdelt.py` & `publications.py`. | **P1** |
| **5** | **Single-Process In-Memory Dedup & Similarity Scaling**: Loading all `entity` + `connection` rows into Python memory works well at ~30k–100k rows (~200–500 MB RAM) but won't scale to 5M+ rows. | Partition `dedup` and `similarity` by **incremental dirty-entity sets** (`updated_since`) and push candidate blocking into SQL / `pgvector` (or Qdrant/OpenSearch kNN) once entity count crosses ~250k. | **P1** |
| **6** | **Pipeline Timeouts on Large HTTP Calls**: Long synchronous `POST /api/system/compute-similarities` calls (> 60s) can hit reverse-proxy / curl idle timeouts (`curl (52)`). | Convert heavy `/api/system/*` pipelines into **async background jobs** returning `202 Accepted` + `job_id` backed by a `pipeline_run` status table (`GET /api/system/jobs/{job_id}`), and trigger them via K8s CronJobs with `job_id` polling. | **P1** |
| **7** | **End-to-End Data Quality & Freshness SLO Monitoring**: Need automated detection if a source silently changes format (like PAP RSS returning bot HTML or EP XML returning 403). | Emit per-source structured counters (`source.name`, `http.status_code`, `rows_extracted`, `zero_row_streak`) to ELK / Cloud Monitoring and fire a **dead-man alert** if any configured source returns 0 rows for 3 consecutive runs. | **P2** |
