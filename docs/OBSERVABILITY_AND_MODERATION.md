# Observability, Admin/Moderator Console & Media Credibility Pipeline

This document describes Caatch's simple, unified observability stack, the **Admin / Moderator Dashboard (`/admin`)**, our investigation into which data-enrichment steps require **Human-in-the-Loop (HITL)** intervention, and how **Media Reliability & Political Leaning (Left / Center / Right)** is integrated into the pipelines.

---

## 1. Simple, Informative Observability Architecture

Caatch splits observability into **two complementary layers** so operators have full visibility into both **application health** and **knowledge-graph data quality** without heavyweight infrastructure sprawl:

```
┌──────────────────────────────────────────────────────────────────────┐
│                   1. App & Infrastructure Telemetry                  │
│  FastAPI ObservabilityMiddleware (ECS JSON + X-Request-ID + ms)      │
│  ──▶ Dev: Self-hosted ELK (Filebeat -> Logstash -> ES -> Kibana)     │
│  ──▶ Staging/Prod: Native JSON stdout -> Cloud Logging / Elastic     │
│  ──▶ CockroachDB Admin UI (:8080) for SQL plans, contention & KV     │
└──────────────────────────────────┬───────────────────────────────────┘
                                   │
                                   ▼
┌──────────────────────────────────────────────────────────────────────┐
│            2. In-App Admin & Data Quality Console (/admin)           │
│  Backed by GET /api/admin/overview, /api/admin/hitl-queue,           │
│  pipeline_run audit table, and 13-check quality_pipeline             │
│                                                                      │
│  • Overview & Pipelines : Health, DB counts, cache size, run logs    │
│  • Data Quality (13)    : Overall score, Golden Links, failure list  │
│  • Media Spectrum       : Left/Center/Right bar, reliability table   │
│  • HITL Review Queue    : Unclassified domains, bios, NER junk purge │
└──────────────────────────────────────────────────────────────────────┘
```

### Key Signals Monitored
1. **Application Health (`ObservabilityMiddleware` + Kibana)**: HTTP request rate, p50/p95/p99 latency by route, 4xx/5xx error spikes, per-request `request_id` correlation.
2. **Pipeline Health (`pipeline_run` table + `/admin`)**: Every run of `deduplicate`, `refresh_weights`, `enrich_descriptions`, `promote_publications`, `compute_similarities`, `media_enrichment`, and `quality_check` records `status`, `started_at`, `finished_at`, `duration_ms`, JSON `summary`, and `error_message`.
3. **Database & Cache Telemetry (`/api/admin/overview` + CockroachDB UI)**: Live counts across all 5 entity types, 4 connection labels, provenance sources, `entity_alias` merge redirects, `media_outlet` registry size, and TTL count-cache occupancy.
4. **Data & Link Quality (`quality_pipeline.py`)**: 13 automated checks scored 0–100 nightly via `caatch-quality-check` CronJob and on-demand in `/admin`.

---

## 2. Human-in-the-Loop (HITL) Investigation: Where Human Intervention Is Needed

Full automation works cleanly for deterministic transforms, math, and high-confidence merges, but **blindly automating ambiguous political/editorial decisions silently corrupts graph quality**. Based on our 134k-entity live dataset audit, here is the exact split:

| Enrichment Stage | Recommended Mode | Why |
| :--- | :--- | :--- |
| **Wikidata QID / Sejm MP deterministic linking** | **Fully Automated** | Stable authoritative IDs (`Q946`, `sejm_mp:term10:mp:148`). |
| **High-confidence deduplication (`sim >= 0.92`)** | **Fully Automated** | Same normalized name + shared neighbors/country + safety vetoes; writes permanent `entity_alias`. |
| **Freshness decay, link weights & reliability scaling** | **Fully Automated** | Pure mathematical curve (`e^(x/24+2)-1`) + reliability/corroboration formula. |
| **Publication promotion & timestamp separation** | **Fully Automated** | Deterministic URL canonicalization and `published_at` vs `occurred_at` separation. |
| **Ambiguous deduplication & homonyms (`0.78–0.91`)** | **Human-in-the-Loop** | Father/son politicians, regional namesakes, or bilingual org names (e.g. `Civic Coalition` vs `Civic Coalition (Koalicja Obywatelska)`) require human judgment to prevent wrongful merges. |
| **Media outlet leaning & reliability overrides** | **Human-in-the-Loop** | Editorial lines shift (e.g. public broadcasters after elections, newly emerging local portals). Moderators classify unknown domains and lock `human_verified = true` so re-seeds never overwrite them. |
| **Top-people missing biographies / fresh cabinet roles** | **Human-in-the-Loop** | Newly appointed officials or regional politicians often lack English Wikipedia summaries; moderator edits lock `origin = 'manual'` so automated ingestion preserves curated bios permanently. |
| **Ambiguous NER person artifacts** | **Human-in-the-Loop** | Obvious patterns (`A Christmas Carol`, `Los Angeles`) are auto-purged in Phase 0, while borderline titles/pen names are surfaced in `/admin` for one-click moderator verification or purge. |
| **Golden-Link registry curation** | **Human-Authored** | Domain experts maintain the expected real-world political links (`GOLDEN_LINK_EXPECTATIONS`) that serve as regression tests for every ingestion run. |

### Moderator Actions Implemented in `/admin` (`backend/app/api/admin.py`)
- **`PUT /api/admin/media-outlets`**: Classify or override a media outlet's leaning & reliability (`human_verified = true`) and immediately re-tag matching `publication` rows.
- **`PATCH /api/admin/entities/{entity_id}`**: Curate name, biography, or country code and lock `origin = 'manual'` so future automated refreshes preserve the moderator's edit.
- **`DELETE /api/admin/entities/{entity_id}`**: Cascade-purge confirmed NER junk entities and invalidate caches.
- **`POST /api/system/jobs/{pipeline_name}`**: Launch non-blocking background jobs (`202 Accepted`) for dedup, weight refresh, bio enrichment, or quality evaluation directly from the console.

---

## 3. Media Outlet Credibility & Political Leaning in the Pipeline

### Data Model (`backend/app/models/media.py`, migration `h5e0f289c4d7`)
- **`media_outlet` table**:
  - `domain` (PK, normalized host e.g. `reuters.com`, `onet.pl`, `rp.pl`, `foxnews.com`)
  - `name`, `aliases_csv` (maps non-URL publisher strings like `"AP"`, `"BBC News"`, `"AFP via France 24"`), `country_code`
  - `political_leaning`: `left`, `center_left`, `center`, `center_right`, `right`, `unknown`
  - `leaning_score`: continuous spectrum `[-1.0, +1.0]`
  - `reliability_tier`: `high`, `medium`, `low`, `unrated`
  - `reliability_score`: factual reliability `[0.0, 1.0]`
  - `is_state_media: bool`, `human_verified: bool`, `notes`
- **Denormalized columns on `entity`** (`media_leaning`, `media_reliability`, indexed by `ix_entity_media_leaning`): populated on `publication` entities by `apply_media_ratings_to_publications()` so SQL queries and quality checks run without expensive runtime URL parsing.

### Starter Registry (`backend/app/services/media_registry.py`)
Includes **57 curated Polish, European, UK, US, and global news outlets** spanning the full ideological spectrum (e.g. Reuters, AP, AFP, BBC, DW, Euronews, Politico EU, FT, PAP, Rzeczpospolita, Notes from Poland, Onet, TVN24, Polsat News, RMF24, Gazeta Wyborcza, OKO.press, Do Rzeczy, wPolityce, Niezależna, TVP Info, Le Monde, Der Spiegel, FAZ, NYT, WSJ, The Guardian, CNN, Fox News, NY Post, Daily Mail, Daily Mirror, Daily Kos, PR Newswire). All starter ratings are transparent and overridable by moderators (`human_verified = true`).

### How Media Quality & Leaning Affect Link Weights (`freshness.py` & `weight_pipeline.py`)
Every link's provenance confidence multiplier is now computed as:

$$\text{provenance\_multiplier} = \text{clamp}\!\Big(\underbrace{\min(1.25,\; 1 + 0.08 \ln(1 + n_{\text{sources}}))}_{\text{source volume}} \times \underbrace{(0.85 + 0.30 \cdot \bar{r})}_{\text{avg reliability } \bar{r} \in [0,1]} \times \underbrace{c_{\text{spectrum}}}_{\text{corroboration}},\; 0.80,\; 1.40\Big)$$

where **cross-spectrum corroboration** $c_{\text{spectrum}}$ rewards events/links independently reported across ideological poles (`left` = `{left, center_left}`, `center`, `right` = `{right, center_right}`):
- 1 spectrum bucket: `1.00×`
- 2 distinct spectrum buckets (e.g. Left + Center, or Left + Right): **`1.06×` (+6% bonus)**
- All 3 spectrum buckets (Left + Center + Right): **`1.12×` (+12% bonus)**

High-reliability wire/broadsheet coverage (`r = 0.95`) boosts link weight (`1.135×`), while unvetted press-release wires or low-factuality tabloids (`r = 0.35`) dampen it (`0.955×`), and stories corroborated across political lines rise naturally to the top!

### Media Diversity Quality Check (#13)
`media_source_diversity` in `quality_pipeline.py` monitors:
1. Rating coverage (% of `publication` rows matched to a `MediaOutlet`)
2. Average factual reliability across rated publications
3. Left / Center / Right balance (warns if any single pole exceeds 70% of classified coverage, or if top publishers remain unclassified in the HITL queue).
