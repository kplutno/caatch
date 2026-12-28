# Caatch Observability Architecture (Per-Environment)

Caatch uses **structured ECS-compatible JSON logging** (`@timestamp`, `level`, `service.name`, `environment`, `request_id`, `http.*`, `latency_ms`, `pipeline.*`) across all services, with **per-environment observability backends** controlled via Helm values (`k8s/values-*.yaml`).

---

## 1. Local Dev (`k8s/values-dev.yaml`) — Self-Hosted Full ELK Stack

Enabled **only in `dev`** (`observability.enabled: true`, `observability.elk.enabled: true`):

- **Elasticsearch (`caatch-elasticsearch`)** — Single-node stateful store with 2Gi PVC, per-environment index template (`caatch-logs-dev-*`), and 7-day ILM retention policy.
- **Logstash (`caatch-logstash`)** — Ingestion pipeline accepting **Filebeat (`:5044`)**, **HTTP JSON (`:8080`)**, and **TCP JSON (`:5000`)**, parsing structured JSON fields, normalizing `environment` & `service.name`, and indexing into `caatch-logs-<env>-YYYY.MM.DD`.
- **Filebeat (`caatch-filebeat` DaemonSet)** — Collects container stdout/stderr JSON logs from all `caatch-*` pods (`backend`, `frontend`, `ingestion` CronJobs, `cockroach`) across every Kind node and forwards them to Logstash `:5044`.
- **Kibana (`caatch-kibana`, exposed at `http://localhost:5601`)** — Pre-provisioned automatically by the `caatch-kibana-dashboards` Helm Job with:
  - Default Data View: **`caatch-logs-dev-*`**
  - Pre-built Dashboard: **`Caatch Observability (dev)`** covering:
    1. Request Volume & HTTP Status Class (`2xx` / `4xx` / `5xx`)
    2. API Latency Percentiles (`p50` / `p95` / `p99` `latency_ms`)
    3. Top API Routes by Traffic & Avg Latency
    4. Log Volume by Service & Level (`backend`, `frontend`, `ingestion`, `cockroach`)
    5. Data Pipeline Runs & Durations (`refresh_weights`, `deduplicate`, `enrich_descriptions`, `promote_publications`, `compute_similarities`)
    6. Recent Warnings & Errors Live Stream

---

## 2. Recommended Strategy for Staging & Production

Running a self-hosted Elasticsearch cluster inside Kubernetes for `staging` and `prod` is **not recommended** unless you have dedicated SRE bandwidth for shard rebalancing, JVM heap tuning, snapshot/restore, and TLS/RBAC rotation.

Instead, keep **`observability.elk.enabled: false`** in `values-staging.yaml` and `values-prod.yaml`, keep **JSON stdout logging enabled** in all workloads, and adopt a **decoupled telemetry collector + managed cloud backend**:

### Recommended Architecture (Zero App Code Changes)

```
┌──────────────────────────────────────────────────────────────────────┐
│  Kubernetes Cluster (staging / prod)                                 │
│                                                                      │
│  caatch-backend (JSON stdout + OpenTelemetry OTLP)                   │
│  caatch-frontend (JSON stdout)                                       │
│  caatch-ingestion CronJobs (JSON stdout)                             │
│          │                                                           │
│          ▼                                                           │
│  Lightweight DaemonSet Collector:                                    │
│  • Fluent Bit (logs: ~20Mi RAM/node)  OR                             │
│  • OpenTelemetry Collector (logs + metrics + traces)                 │
└──────────┬───────────────────────────────────────────────────────────┘
           │  TLS + API Key / Workload Identity (IRSA / Workload Identity)
           ▼
┌──────────────────────────────────────────────────────────────────────┐
│  Managed Cloud Observability Backend (per environment)               │
│  • Option A (Cloud-Native): GCP Cloud Logging + Cloud Monitoring     │
│  • Option B (AWS): Amazon OpenSearch Service + CloudWatch + X-Ray    │
│  • Option C (Elastic): Elastic Cloud (Managed Elasticsearch+Kibana)  │
│  • Option D (Open-Source Managed): Grafana Cloud (Loki+Tempo+Mimir)  │
└──────────────────────────────────────────────────────────────────────┘
```

### Provider Comparison for Staging & Production

| Provider | Best When | Logs | Metrics & Dashboards | Distributed Tracing | Est. Staging/Prod Ops Burden |
|---|---|---|---|---|---|
| **Elastic Cloud (Managed ELK)** | You want the **exact same Kibana dashboards & ES queries** as local dev | Managed Elasticsearch (Hot/Warm/Cold ILM) | Kibana + Elastic APM | Elastic APM (OTLP) | Very Low — import the exact same `caatch-kibana-dashboards` NDJSON! |
| **GCP Cloud Logging + Cloud Monitoring** | Deploying on GKE | Native GKE stdout JSON auto-ingested (zero DaemonSet needed!) | Cloud Monitoring + MQL | Cloud Trace (OTLP) | Lowest on GCP — uses GKE Workload Identity |
| **AWS OpenSearch + Fluent Bit** | Deploying on EKS | Fluent Bit -> Amazon OpenSearch (ES-compatible) | OpenSearch Dashboards / Managed Grafana | AWS X-Ray / ADOT | Low — IAM IRSA auth, zero static secrets |
| **Grafana Cloud (Loki + Mimir + Tempo)** | Cost-sensitive high-volume logs (Cheapest per GB) | Grafana Loki (label-indexed, no full-text inverted index overhead) | Grafana Dashboards | Grafana Tempo (OTLP) | Low — single OTel Collector exports all 3 signals |

### Key Staging vs. Production Guardrails

1. **Strict Environment Isolation**: Separate indices / projects per environment (`caatch-logs-staging-*` vs `caatch-logs-prod-*`) with separate IAM/RBAC roles so staging noise never triggers prod pager alerts.
2. **Tiered Retention & Cost Control**:
   - `dev`: 7 days hot (local PVC, single node).
   - `staging`: 14 days hot, then delete.
   - `prod`: 30 days hot (SSD), 90 days warm/cold object storage (S3/GCS), 365 days compliance archive if required.
3. **Health-Check & Sampling Filtering**: Drop successful `GET /api/health` 200 logs at the collector layer (already excluded from Logstash HTTP shipping in `observability.py`) and sample `INFO` logs only if traffic exceeds budget while retaining **100% of `WARN`, `ERROR`, `5xx`, and `pipeline_run` events**.
4. **PII & Secret Redaction**: Strip `Authorization`, `Cookie`, and query-param tokens at the Fluent Bit / Logstash / OTel Collector filter layer before indexing.
5. **Actionable SLO Alerts (Prod)**:
   - API `5xx` rate > `1%` over 5 min (page)
   - API `p95 latency_ms` > `1000ms` over 10 min (warn)
   - Any `caatch-ingest-stream` / `caatch-weight-refresh` / `caatch-dedup` CronJob failing 2 consecutive runs (warn)
   - Zero `pipeline.refresh_weights` events in 12 hours (dead-man switch alert)
6. **Zero-Secret Auth**: Use GKE Workload Identity / AWS IRSA / External Secrets Operator for cloud credentials — never commit API keys into `values-*.yaml`.

### Switching Providers Later in Helm

Because `caatch-backend` emits standard ECS JSON to `stdout`, switching staging/prod to a cloud provider only requires setting values in `k8s/values-staging.yaml` or `k8s/values-prod.yaml` (e.g., enabling a Fluent Bit / OTel Collector chart or pointing `observability.externalLogstashUrl` / `observability.provider` to Elastic Cloud or AWS OpenSearch).
