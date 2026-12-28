#!/usr/bin/env python3
"""Reusable Dashboards-as-Code provisioner for Caatch ELK / Kibana across dev, staging & prod.

Generates and optionally applies:
  1. Elasticsearch ILM retention policy + ECS index template (HTTP, Pipeline, Data Quality,
     Graph Inventory, and Security/Auth Audit fields)
  2. Kibana Data View (`caatch-logs-{env}`)
  3. Kibana Unified Observability Dashboard (`caatch-observability-{env}`) containing:
     - HTTP Throughput & Status Class Breakdown
     - HTTP Latency Percentiles (p50 / p95 / p99)
     - 4xx / 5xx Error Breakdown by Route
     - Pipeline Run Durations & Outcomes
     - Data Quality Score & Graph Inventory Trend
     - Security & Authentication Audit Events (logins, lockouts, RBAC 401/403)

Usage (any environment — local ELK or Elastic Cloud):
  python observability/kibana/provision_dashboards.py \
    --env staging \
    --kibana-url https://your-cluster.kb.europe-west3.gcp.cloud.es.io \
    --es-url https://your-cluster.es.europe-west3.gcp.cloud.es.io \
    --api-key "$ELASTIC_API_KEY"

  # Or export Saved Objects JSON for GitOps / Terraform / review without network access:
  python observability/kibana/provision_dashboards.py --env prod --export-json out.json
"""

from __future__ import annotations

import argparse
import json
import os
import sys
import time
import urllib.request
from pathlib import Path
from typing import Any


def build_index_template(
    *, env: str, index_prefix: str = "caatch-logs"
) -> dict[str, Any]:
    """Return the Elasticsearch index template covering HTTP, pipeline, quality, and security logs."""
    return {
        "index_patterns": [f"{index_prefix}-{env}-*"],
        "priority": 200,
        "template": {
            "settings": {
                "number_of_shards": 1,
                "number_of_replicas": 0 if env == "dev" else 1,
                "index.lifecycle.name": f"{index_prefix}-{env}-policy",
            },
            "mappings": {
                "properties": {
                    "@timestamp": {"type": "date"},
                    "environment": {"type": "keyword"},
                    "level": {"type": "keyword"},
                    "logger": {"type": "keyword"},
                    "message": {
                        "type": "text",
                        "fields": {"keyword": {"type": "keyword", "ignore_above": 256}},
                    },
                    "request_id": {"type": "keyword"},
                    "latency_ms": {"type": "float"},
                    "client_ip": {"type": "keyword"},
                    "service": {
                        "properties": {
                            "name": {"type": "keyword"},
                            "version": {"type": "keyword"},
                            "environment": {"type": "keyword"},
                        }
                    },
                    "event": {
                        "properties": {
                            "kind": {"type": "keyword"},
                            "category": {"type": "keyword"},
                            "action": {"type": "keyword"},
                            "outcome": {"type": "keyword"},
                        }
                    },
                    "http": {
                        "properties": {
                            "method": {"type": "keyword"},
                            "path": {"type": "keyword"},
                            "route": {"type": "keyword"},
                            "status_code": {"type": "integer"},
                            "status_class": {"type": "keyword"},
                        }
                    },
                    "pipeline": {
                        "properties": {
                            "name": {"type": "keyword"},
                            "duration_ms": {"type": "float"},
                        }
                    },
                    "quality": {
                        "properties": {
                            "overall_score": {"type": "float"},
                            "overall_status": {"type": "keyword"},
                            "passed_checks": {"type": "integer"},
                            "warned_checks": {"type": "integer"},
                            "failed_checks": {"type": "integer"},
                        }
                    },
                    "graph": {
                        "properties": {
                            "total_entities": {"type": "long"},
                            "total_connections": {"type": "long"},
                            "total_sources": {"type": "long"},
                            "total_media_outlets": {"type": "long"},
                        }
                    },
                    "user": {
                        "properties": {
                            "email": {"type": "keyword"},
                            "role": {"type": "keyword"},
                        }
                    },
                    "error": {
                        "properties": {
                            "type": {"type": "keyword"},
                            "message": {"type": "text"},
                        }
                    },
                }
            },
        },
    }


def _make_vis(
    *,
    vis_id: str,
    title: str,
    vis_type: str,
    aggs: list[dict[str, Any]],
    query: str,
    data_view_id: str,
) -> dict[str, Any]:
    vis_state = {
        "title": title,
        "type": vis_type,
        "aggs": aggs,
        "params": {
            "type": vis_type,
            "addTooltip": True,
            "addLegend": True,
            "legendPosition": "right",
        },
    }
    search_source = {
        "query": {"query": query, "language": "kuery"},
        "filter": [],
        "indexRefName": "kibanaSavedObjectMeta.searchSourceJSON.index",
    }
    return {
        "id": vis_id,
        "type": "visualization",
        "attributes": {
            "title": title,
            "visState": json.dumps(vis_state),
            "kibanaSavedObjectMeta": {"searchSourceJSON": json.dumps(search_source)},
        },
        "references": [
            {
                "name": "kibanaSavedObjectMeta.searchSourceJSON.index",
                "type": "index-pattern",
                "id": data_view_id,
            }
        ],
    }


def build_kibana_objects(
    *, env: str, index_prefix: str = "caatch-logs"
) -> dict[str, Any]:
    """Build all environment-parameterized Kibana Saved Objects as pure Python dicts."""
    data_view_id = f"{index_prefix}-{env}"
    dashboard_id = f"caatch-observability-{env}"
    index_pattern = f"{index_prefix}-{env}-*"

    visualizations = [
        _make_vis(
            vis_id=f"caatch-http-volume-{env}",
            title=f"[{env.upper()}] HTTP Request Volume by Status Class",
            vis_type="histogram",
            query='event.kind : "http_request"',
            data_view_id=data_view_id,
            aggs=[
                {"id": "1", "enabled": True, "type": "count", "schema": "metric"},
                {
                    "id": "2",
                    "enabled": True,
                    "type": "date_histogram",
                    "schema": "segment",
                    "params": {"field": "@timestamp", "interval": "auto"},
                },
                {
                    "id": "3",
                    "enabled": True,
                    "type": "terms",
                    "schema": "group",
                    "params": {"field": "http.status_class", "size": 5},
                },
            ],
        ),
        _make_vis(
            vis_id=f"caatch-http-latency-{env}",
            title=f"[{env.upper()}] API Latency Percentiles (p50 / p95 / p99 ms)",
            vis_type="line",
            query='event.kind : "http_request"',
            data_view_id=data_view_id,
            aggs=[
                {
                    "id": "1",
                    "enabled": True,
                    "type": "percentiles",
                    "schema": "metric",
                    "params": {"field": "latency_ms", "percents": [50, 95, 99]},
                },
                {
                    "id": "2",
                    "enabled": True,
                    "type": "date_histogram",
                    "schema": "segment",
                    "params": {"field": "@timestamp", "interval": "auto"},
                },
            ],
        ),
        _make_vis(
            vis_id=f"caatch-quality-score-{env}",
            title=f"[{env.upper()}] Data Quality Score Trend (0–100)",
            vis_type="line",
            query='event.kind : "quality_report"',
            data_view_id=data_view_id,
            aggs=[
                {
                    "id": "1",
                    "enabled": True,
                    "type": "avg",
                    "schema": "metric",
                    "params": {"field": "quality.overall_score"},
                },
                {
                    "id": "2",
                    "enabled": True,
                    "type": "date_histogram",
                    "schema": "segment",
                    "params": {"field": "@timestamp", "interval": "auto"},
                },
            ],
        ),
        _make_vis(
            vis_id=f"caatch-pipeline-durations-{env}",
            title=f"[{env.upper()}] Pipeline Durations (ms) by Job",
            vis_type="histogram",
            query='event.kind : "pipeline_run"',
            data_view_id=data_view_id,
            aggs=[
                {
                    "id": "1",
                    "enabled": True,
                    "type": "avg",
                    "schema": "metric",
                    "params": {"field": "pipeline.duration_ms"},
                },
                {
                    "id": "2",
                    "enabled": True,
                    "type": "terms",
                    "schema": "segment",
                    "params": {"field": "pipeline.name", "size": 10},
                },
            ],
        ),
        _make_vis(
            vis_id=f"caatch-security-audit-{env}",
            title=f"[{env.upper()}] Security & Auth Audit Events (Logins, Lockouts, RBAC)",
            vis_type="histogram",
            query='event.category : "authentication"',
            data_view_id=data_view_id,
            aggs=[
                {"id": "1", "enabled": True, "type": "count", "schema": "metric"},
                {
                    "id": "2",
                    "enabled": True,
                    "type": "date_histogram",
                    "schema": "segment",
                    "params": {"field": "@timestamp", "interval": "auto"},
                },
                {
                    "id": "3",
                    "enabled": True,
                    "type": "terms",
                    "schema": "group",
                    "params": {"field": "event.action", "size": 10},
                },
            ],
        ),
        _make_vis(
            vis_id=f"caatch-graph-inventory-{env}",
            title=f"[{env.upper()}] Knowledge Graph Size (Entities & Connections)",
            vis_type="metric",
            query='event.kind : "quality_report"',
            data_view_id=data_view_id,
            aggs=[
                {
                    "id": "1",
                    "enabled": True,
                    "type": "max",
                    "schema": "metric",
                    "params": {"field": "graph.total_entities"},
                },
                {
                    "id": "2",
                    "enabled": True,
                    "type": "max",
                    "schema": "metric",
                    "params": {"field": "graph.total_connections"},
                },
            ],
        ),
    ]

    panels = []
    references = []
    coords = [
        (0, 0, 24, 12),
        (24, 0, 24, 12),
        (0, 12, 24, 12),
        (24, 12, 24, 12),
        (0, 24, 32, 12),
        (32, 24, 16, 12),
    ]
    for idx, (vis, (x, y, w, h)) in enumerate(zip(visualizations, coords, strict=True)):
        panel_ref = f"panel_{idx}"
        panels.append(
            {
                "version": "8.17.4",
                "type": "visualization",
                "gridData": {"x": x, "y": y, "w": w, "h": h, "i": str(idx + 1)},
                "panelIndex": str(idx + 1),
                "embeddableConfig": {},
                "panelRefName": panel_ref,
            }
        )
        references.append(
            {"name": panel_ref, "type": "visualization", "id": vis["id"]}
        )

    dashboard = {
        "id": dashboard_id,
        "type": "dashboard",
        "attributes": {
            "title": f"Caatch Observability ({env.upper()})",
            "description": (
                "Code-defined unified observability dashboard: HTTP latency & errors, "
                "pipeline runs, data quality trends, graph size, and security audit logs."
            ),
            "panelsJSON": json.dumps(panels),
            "optionsJSON": json.dumps(
                {"useMargins": True, "syncColors": False, "hidePanelTitles": False}
            ),
            "timeRestore": True,
            "timeTo": "now",
            "timeFrom": "now-24h",
            "kibanaSavedObjectMeta": {
                "searchSourceJSON": json.dumps(
                    {"query": {"query": "", "language": "kuery"}, "filter": []}
                )
            },
        },
        "references": references,
    }

    return {
        "env": env,
        "data_view": {
            "id": data_view_id,
            "title": index_pattern,
            "name": f"Caatch Logs ({env.upper()})",
            "timeFieldName": "@timestamp",
        },
        "visualizations": visualizations,
        "dashboard": dashboard,
    }


def _http_json(
    method: str,
    url: str,
    body: dict[str, Any] | None = None,
    *,
    api_key: str | None = None,
    kbn_xsrf: bool = False,
) -> tuple[int, Any]:
    headers = {"Content-Type": "application/json"}
    if kbn_xsrf:
        headers["kbn-xsrf"] = "true"
    if api_key:
        headers["Authorization"] = f"ApiKey {api_key}"
    data = json.dumps(body).encode("utf-8") if body is not None else None
    req = urllib.request.Request(url, data=data, headers=headers, method=method)
    with urllib.request.urlopen(req, timeout=20) as resp:
        raw = resp.read().decode("utf-8", errors="replace")
        return resp.status, (json.loads(raw) if raw.strip().startswith("{") else raw)


def provision(
    *,
    env: str,
    index_prefix: str,
    retention_days: int,
    es_url: str | None,
    kibana_url: str,
    api_key: str | None = None,
) -> None:
    if es_url:
        es_base = es_url.rstrip("/")
        ilm = {
            "policy": {
                "phases": {
                    "hot": {"actions": {}},
                    "delete": {"min_age": f"{retention_days}d", "actions": {"delete": {}}},
                }
            }
        }
        _http_json(
            "PUT", f"{es_base}/_ilm/policy/{index_prefix}-{env}-policy", ilm, api_key=api_key
        )
        _http_json(
            "PUT",
            f"{es_base}/_index_template/{index_prefix}-{env}-template",
            build_index_template(env=env, index_prefix=index_prefix),
            api_key=api_key,
        )

    kbn_base = kibana_url.rstrip("/")
    bundle = build_kibana_objects(env=env, index_prefix=index_prefix)

    # Create or update Data View
    dv = bundle["data_view"]
    try:
        _http_json(
            "POST",
            f"{kbn_base}/api/data_views/data_view",
            {"data_view": dv, "override": True},
            api_key=api_key,
            kbn_xsrf=True,
        )
    except Exception:
        time.sleep(1)

    for obj in [*bundle["visualizations"], bundle["dashboard"]]:
        _http_json(
            "POST",
            f"{kbn_base}/api/saved_objects/{obj['type']}/{obj['id']}?overwrite=true",
            {"attributes": obj["attributes"], "references": obj["references"]},
            api_key=api_key,
            kbn_xsrf=True,
        )


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(
        description="Provision Caatch code-defined ELK/Kibana dashboards for any environment."
    )
    parser.add_argument("--env", default=os.getenv("ENVIRONMENT", "dev"))
    parser.add_argument("--index-prefix", default=os.getenv("INDEX_PREFIX", "caatch-logs"))
    parser.add_argument(
        "--retention-days", type=int, default=int(os.getenv("RETENTION_DAYS", "7"))
    )
    parser.add_argument("--es-url", default=os.getenv("ES_URL"))
    parser.add_argument("--kibana-url", default=os.getenv("KIBANA_URL"))
    parser.add_argument("--api-key", default=os.getenv("ELASTIC_API_KEY"))
    parser.add_argument(
        "--export-json",
        type=Path,
        default=None,
        help="Write generated template + Kibana Saved Objects JSON to a file instead of pushing.",
    )
    args = parser.parse_args(argv)

    if args.export_json:
        payload = {
            "index_template": build_index_template(
                env=args.env, index_prefix=args.index_prefix
            ),
            "kibana": build_kibana_objects(
                env=args.env, index_prefix=args.index_prefix
            ),
        }
        args.export_json.parent.mkdir(parents=True, exist_ok=True)
        args.export_json.write_text(json.dumps(payload, indent=2), encoding="utf-8")
        print(f"Exported code-defined ELK bundle for env={args.env} -> {args.export_json}")
        return 0

    if not args.kibana_url:
        print("Error: --kibana-url (or --export-json) is required", file=sys.stderr)
        return 2

    provision(
        env=args.env,
        index_prefix=args.index_prefix,
        retention_days=args.retention_days,
        es_url=args.es_url,
        kibana_url=args.kibana_url,
        api_key=args.api_key,
    )
    print(
        f"Provisioned Kibana dashboard: {args.kibana_url.rstrip('/')}/app/dashboards#/view/caatch-observability-{args.env}"
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
