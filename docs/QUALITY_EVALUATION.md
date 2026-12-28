# Caatch Automated Data Quality Evaluation & Golden-Link Verification

The **Data Quality Evaluation Pipeline** (`backend/app/services/quality_pipeline.py`) executes **13 weighted, SQL-native checks** across the live knowledge graph after ingestion, deduplication, enrichment, and link-weight updates. Every execution is persisted to `pipeline_run` so quality trends, regressions, and golden-link gaps are tracked over time.

---

## 1. Execution & Integration Points

| Interface | Endpoint / Command | Purpose |
| :--- | :--- | :--- |
| **HTTP API (Sync)** | `POST /api/system/quality-check` | Runs all 13 checks, persists a `PipelineRun`, returns full `QualityReport` |
| **HTTP API (Async)** | `POST /api/system/jobs/quality_check` | Returns `202 Accepted` + pollable `run_id` |
| **Report History** | `GET /api/system/quality-reports` | Returns recent persisted `QualityReport` snapshots |
| **Admin UI** | `/admin` → **Data Quality (13 Checks)** | Visual scorecard, pass/warn/fail badges, sample failure drill-down, one-click re-run |
| **CLI Gate** | `caatch-ingest quality-check --fail-on-error --min-score 75` | Prints per-check table; exits `2` on failure for CI/CronJob alerting |
| **K8s CronJob** | `caatch-quality-check` (`45 5 * * *`) | Runs nightly after dedup (`04:15`), similarity (`04:30`), and enrichment (`05:00`) |

---

## 2. Composite Scoring Formula

Each check $i \in \{1 \dots 13\}$ produces a score $s_i \in [0, 100]$, a status (`pass`, `warn`, `fail`), metrics, and up to 15 sample failure strings. The overall score is a weighted average:

$$\text{overall\_score} = \frac{\sum_{i=1}^{13} w_i \cdot s_i}{\sum_{i=1}^{13} w_i}$$

- **`pass`**: `failed_checks == 0`, `warned_checks == 0`, and `overall_score >= 88.0`.
- **`warn`**: `failed_checks == 0` and `overall_score >= 70.0`.
- **`fail`**: `failed_checks > 0` or `overall_score < 70.0`.

---

## 3. All 13 Quality Checks

| # | Check Name | Category | Weight | What It Verifies |
| :- | :--- | :--- | :-: | :--- |
| 1 | `golden_links` | Accuracy | **20** | Verifies 14 obvious real-world political links (Donald Tusk → Civic Platform/Poland, Jarosław Kaczyński → PiS/Sejm, Radosław Sikorski → Civic Platform, Andrzej Duda → PiS, Karol Nawrocki → Poland, Marco Rubio → Republican Party/US, Donald Trump → Republican Party, Mark Rutte → NATO, Ursula von der Leyen → CDU/EU, Friedrich Merz → CDU, Emmanuel Macron → Renaissance, Volodymyr Zelenskyy → Ukraine). |
| 2 | `domain_schema_compliance` | Integrity | **12** | SQL `GROUP BY` across `(source.type, label, target.type)` enforcing `ALLOWED_CONNECTIONS` and zero self-loops (`source_id == target_id`). |
| 3 | `ner_person_hygiene` | Accuracy | **10** | Detects non-person places/orgs (`los angeles`, `white house`), leading English articles (`a `, `an `, `the `), digits, single-word non-Wikidata names, and repeated-token stutters in `person` entities (with strict scrutiny of the Top-200 people). |
| 4 | `description_quality` | Completeness | **10** | Counts unresolved GDELT placeholder text (`Public figure mentioned in...`) and measures real-biography coverage among Top-100 highest-relevance people. |
| 5 | `top_people_completeness` | Completeness | **10** | Measures the fraction of Top-50 people having ≥1 linked `event`, ≥1 `organization`/`place` link, and a `wikipedia` provenance source. |
| 6 | `regional_coverage` | Coverage | **8** | Verifies healthy entity counts across all 4 core UI scopes: `WORLD`, `EUROPE`, `US`, and `POLAND`. |
| 7 | `publication_timestamp_separation` | Integrity | **6** | Confirms `publication` rows store article creation time in `published_at` (`>= 95%` populated) with `occurred_at IS NULL` (cleanly separated from `event.occurred_at`). |
| 8 | `provenance_coverage` | Provenance | **6** | Measures % of entities backed by at least one `source_reference` record. |
| 9 | `weight_freshness_consistency` | Freshness | **6** | Checks % of connections with non-null `weight_updated_at`, freshness within 48h, and zero out-of-range `weight < 0` or `freshness ∉ [0, 1]`. |
| 10 | `duplicate_rate` | Integrity | **5** | SQL exact normalized-name duplicate ratio across all 5 entity types (`<= 1%` pass, `<= 3%` warn). |
| 11 | `media_source_diversity` | Provenance | **5** | Measures % of `publication` entities mapped to a rated `MediaOutlet`, average factual reliability, and Left / Center / Right balance (flags ideological skew `> 70%`). |
| 12 | `temporal_validity` | Integrity | **4** | Verifies zero inverted date ranges (`ended_at < occurred_at`, `end_time < start_time`) and zero implausible far-future events (`occurred_at > now + 3d`). |
| 13 | `ingestion_recency` | Freshness | **3** | Confirms latest `ingested_at` / `event.occurred_at` meets the 72-hour freshness SLA. |

---

## 4. Extending Golden-Link Expectations

Golden links live in `GOLDEN_LINK_EXPECTATIONS` inside `backend/app/services/quality_pipeline.py`. Adding a new assertion requires one `GoldenLinkExpectation(...)` entry specifying:
- `person_name` (matched case- and diacritic-insensitively)
- `label` (`MEMBER_OF`, `LOCATED_IN`, `ATTENDED`)
- `counterpart_type` (`organization`, `place`, `event`)
- `acceptable_counterparts` (tuple of canonical names / bilingual aliases)
- `rationale` (human-readable reason shown in reports)

Unit tests in `backend/tests/test_quality_pipeline.py` verify both a clean passing graph (`>= 95/100`) and intentional defect injection (missing golden links, schema violations, self-loops, NER junk, placeholders, leaked `occurred_at`, and inverted dates).
