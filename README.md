# Caatch

**Caatch** tracks public figures, news storylines, organizations, places, and media publications in a clean, fast political knowledge graph.

## Architecture

Caatch is strictly separated into three layers:

```
caatch/
├── frontend/    # Next.js UI (pure presentation & async API calls)
├── backend/     # Thin async FastAPI API (indexed DB reads/writes, auth, HITL — zero CPU compute)
├── pipelines/   # All batch computation jobs, ONNX embeddings, YAML reference data & Parquet snapshots
│   └── data/    # Static reference YAML (media outlets, geo scopes, weight policies, golden links)
├── k8s/         # Helm chart (CockroachDB, API, UI, 4 batch CronJobs, optional ELK stack)
├── docs/        # Full documentation (published via GitHub Pages)
└── tests/       # End-to-end Kubernetes integration tests
```

- **Zero CPU compute in `backend/` and `frontend/`:** The HTTP API reads precomputed read projections (`person_feed_scope_rank`, `person_feed_projection`, `event_mention_projection`) directly from CockroachDB with zero application caching.
- **YAML-seeded, DB-editable reference data:** Curated media outlets, geopolitical scopes, and link weight policies live in `pipelines/data/*.yaml`, are loaded into CockroachDB by `pipelines/`, and can be overridden live in the database via the Admin API (`human_verified = true` edits are preserved across reloads).

## Batch Pipelines (4 Kubernetes CronJobs)

| CronJob | Schedule | Purpose |
|---|---|---|
| `caatch-projections` | Every 2 min | Drains `dirty_work_queue` and refreshes affected homepage cards & event mentions |
| `caatch-live-sync` | Every 15 min | Streams GDELT & European/Polish RSS press, groups multilingual English Storylines, refreshes feeds |
| `caatch-graph-maintenance` | Every 6 hours | Syncs YAML reference configs, recomputes weights, deduplicates entities, enriches bios, scans duplicate & similar people |
| `caatch-quality-backup` | Daily 04:00 UTC | Runs all 13 quality checks, compacts Parquet partitions, and exports a checksummed DB snapshot |

## Quick Start

### Deploy Locally (Kubernetes + Helm)

```bash
./deploy.sh dev
```

| Service | Local URL |
|---|---|
| Web UI | <http://localhost:3000> |
| Backend API | <http://localhost:8000> |
| Kibana (dev ELK) | <http://localhost:5601> |

### Run Locally & Verify

```bash
# Run all checks (backend, pipelines, frontend)
./presubmit.sh

# Individual suites
cd backend   && poetry run ruff check . && poetry run mypy . && poetry run pytest tests/
cd pipelines && poetry run ruff check . && poetry run pytest tests/
cd frontend  && npm run lint && npm test && npm run build
```

See [docs/](docs/) for full architecture, data model, and pipeline documentation.
