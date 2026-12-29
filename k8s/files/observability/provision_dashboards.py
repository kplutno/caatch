#!/usr/bin/env python3
"""Single-source Dashboards-as-Code provisioner for Caatch ELK / Kibana across dev, staging & prod.

Reads declarative configuration from `dashboards.json` (co-located beside this script or passed via
`--config`) and provisions:
  1. Elasticsearch ILM retention policy + ECS index template
  2. Kibana Data View (`caatch-logs-{env}`), optionally set as default
  3. Kibana Visualizations, Saved Searches, and Dashboards:
     - `caatch-observability-{env}`: Master API, Latency, Routes, Services, Pipelines, Quality, Graph & Security dashboard
     - `caatch-pipelines-{env}`: Dedicated Ingestion & Precompute Pipelines dashboard

Zero external dependencies (Python 3.12 stdlib only) — runs identically inside Kubernetes Helm Jobs
(`python:3.12-slim`) and locally against Elastic Cloud / self-hosted ELK.

Usage:
  # Provision local / K8s ELK (waiting for readiness + setting default Data View):
  python observability/kibana/provision_dashboards.py \
    --env dev --es-url http://caatch-elasticsearch:9200 --kibana-url http://caatch-kibana:5601 \
    --wait --set-default-data-view

  # Provision Elastic Cloud staging/prod with API key:
  python observability/kibana/provision_dashboards.py \
    --env prod --es-url "$ES_URL" --kibana-url "$KIBANA_URL" --api-key "$ELASTIC_API_KEY"

  # Export rendered Saved Objects JSON without network access:
  python observability/kibana/provision_dashboards.py --env prod --export-json out.json
"""

from __future__ import annotations

import argparse
import json
import os
import sys
import time
import urllib.error
import urllib.request
from pathlib import Path
from typing import Any

DEFAULT_SPEC_PATH = Path(__file__).resolve().parent / "dashboards.json"


def load_dashboard_spec(spec_path: Path | None = None) -> dict[str, Any]:
    """Load the declarative JSON ELK dashboard specification from disk."""
    path = spec_path or DEFAULT_SPEC_PATH
    return json.loads(path.read_text(encoding="utf-8"))


def _render_str(value: str, tokens: dict[str, str]) -> str:
    out = value
    for key, replacement in tokens.items():
        out = out.replace("{" + key + "}", replacement)
    return out


def build_ilm_policy(*, retention_days: int) -> dict[str, Any]:
    """Build the Elasticsearch ILM retention policy."""
    return {
        "policy": {
            "phases": {
                "hot": {"actions": {}},
                "delete": {
                    "min_age": f"{retention_days}d",
                    "actions": {"delete": {}},
                },
            }
        }
    }


def build_index_template(
    *,
    env: str,
    index_prefix: str = "caatch-logs",
    spec: dict[str, Any] | None = None,
) -> dict[str, Any]:
    """Render the Elasticsearch index template from the declarative spec."""
    cfg = spec or load_dashboard_spec()
    tpl = cfg["index_template"]
    return {
        "index_patterns": [f"{index_prefix}-{env}-*"],
        "priority": int(tpl.get("priority", 200)),
        "template": {
            "settings": {
                "number_of_shards": 1,
                "number_of_replicas": 0 if env == "dev" else 1,
                "index.lifecycle.name": f"{index_prefix}-{env}-policy",
            },
            "mappings": tpl["mappings"],
        },
    }


def _make_vis(
    *,
    vis_spec: dict[str, Any],
    tokens: dict[str, str],
    data_view_id: str,
) -> dict[str, Any]:
    vis_id = _render_str(vis_spec["id"], tokens)
    title = _render_str(vis_spec["title"], tokens)
    query = _render_str(vis_spec.get("query", ""), tokens)
    vis_state = {
        "title": title,
        "type": vis_spec["type"],
        "aggs": vis_spec["aggs"],
        "params": vis_spec.get("params", {"type": vis_spec["type"]}),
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
            "uiStateJSON": "{}",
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


def _make_search(
    *,
    search_spec: dict[str, Any],
    tokens: dict[str, str],
    data_view_id: str,
) -> dict[str, Any]:
    search_id = _render_str(search_spec["id"], tokens)
    title = _render_str(search_spec["title"], tokens)
    query = _render_str(search_spec.get("query", ""), tokens)
    search_source = {
        "query": {"query": query, "language": "kuery"},
        "filter": [],
        "indexRefName": "kibanaSavedObjectMeta.searchSourceJSON.index",
    }
    return {
        "id": search_id,
        "type": "search",
        "attributes": {
            "title": title,
            "columns": list(search_spec.get("columns", [])),
            "sort": [["@timestamp", "desc"]],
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


def _make_dashboard(
    *,
    dash_spec: dict[str, Any],
    tokens: dict[str, str],
    kibana_version: str,
) -> dict[str, Any]:
    dash_id = _render_str(dash_spec["id"], tokens)
    title = _render_str(dash_spec["title"], tokens)
    description = _render_str(dash_spec.get("description", ""), tokens)
    panels: list[dict[str, Any]] = []
    references: list[dict[str, str]] = []

    for idx, panel_def in enumerate(dash_spec["panels"], start=1):
        panel_ref = f"panel_{idx}"
        grid = panel_def["grid"]
        panels.append(
            {
                "version": kibana_version,
                "type": panel_def["type"],
                "gridData": {
                    "x": int(grid["x"]),
                    "y": int(grid["y"]),
                    "w": int(grid["w"]),
                    "h": int(grid["h"]),
                    "i": str(idx),
                },
                "panelIndex": str(idx),
                "embeddableConfig": {},
                "panelRefName": panel_ref,
            }
        )
        references.append(
            {
                "name": panel_ref,
                "type": panel_def["type"],
                "id": _render_str(panel_def["ref_id"], tokens),
            }
        )

    return {
        "id": dash_id,
        "type": "dashboard",
        "attributes": {
            "title": title,
            "description": description,
            "panelsJSON": json.dumps(panels),
            "optionsJSON": json.dumps(
                {"useMargins": True, "syncColors": True, "hidePanelTitles": False}
            ),
            "timeRestore": True,
            "timeTo": dash_spec.get("timeTo", "now"),
            "timeFrom": dash_spec.get("timeFrom", "now-24h"),
            "kibanaSavedObjectMeta": {
                "searchSourceJSON": json.dumps(
                    {"query": {"query": "", "language": "kuery"}, "filter": []}
                )
            },
        },
        "references": references,
    }


def build_kibana_objects(
    *,
    env: str,
    index_prefix: str = "caatch-logs",
    spec: dict[str, Any] | None = None,
) -> dict[str, Any]:
    """Render all environment-parameterized Kibana Saved Objects from `dashboards.json`."""
    cfg = spec or load_dashboard_spec()
    kibana_version = str(cfg.get("kibana_version", "8.17.4"))
    data_view_id = f"{index_prefix}-{env}"
    index_pattern = f"{index_prefix}-{env}-*"
    tokens = {
        "env": env,
        "ENV": env.upper(),
        "index_prefix": index_prefix,
        "data_view_id": data_view_id,
    }

    visualizations = [
        _make_vis(vis_spec=v, tokens=tokens, data_view_id=data_view_id)
        for v in cfg.get("visualizations", [])
    ]
    saved_searches = [
        _make_search(search_spec=s, tokens=tokens, data_view_id=data_view_id)
        for s in cfg.get("saved_searches", [])
    ]
    dashboards = [
        _make_dashboard(dash_spec=d, tokens=tokens, kibana_version=kibana_version)
        for d in cfg.get("dashboards", [])
    ]

    dv_extras = cfg.get("data_view", {})
    data_view: dict[str, Any] = {
        "id": data_view_id,
        "title": index_pattern,
        "name": f"Caatch Logs ({env.upper()})",
        "timeFieldName": "@timestamp",
    }
    if dv_extras.get("runtimeFieldMap"):
        data_view["runtimeFieldMap"] = dv_extras["runtimeFieldMap"]
    if dv_extras.get("fieldFormats"):
        data_view["fieldFormats"] = dv_extras["fieldFormats"]

    return {
        "env": env,
        "data_view": data_view,
        "visualizations": visualizations,
        "saved_searches": saved_searches,
        "dashboards": dashboards,
        "dashboard": dashboards[0] if dashboards else None,
    }


def _http_json(
    method: str,
    url: str,
    body: dict[str, Any] | None = None,
    *,
    api_key: str | None = None,
    kbn_xsrf: bool = False,
    timeout: int = 20,
) -> tuple[int, Any]:
    headers = {"Content-Type": "application/json"}
    if kbn_xsrf:
        headers["kbn-xsrf"] = "true"
    if api_key:
        headers["Authorization"] = f"ApiKey {api_key}"
    data = json.dumps(body).encode("utf-8") if body is not None else None
    req = urllib.request.Request(url, data=data, headers=headers, method=method)
    with urllib.request.urlopen(req, timeout=timeout) as resp:
        raw = resp.read().decode("utf-8", errors="replace")
        return resp.status, (json.loads(raw) if raw.strip().startswith("{") else raw)


def _wait_for_service(
    name: str,
    url: str,
    check_fn: Any,
    *,
    api_key: str | None = None,
    max_wait: int = 300,
) -> None:
    print(f"Waiting for {name} at {url}...", flush=True)
    deadline = time.time() + max_wait
    while time.time() < deadline:
        try:
            status, data = _http_json("GET", url, api_key=api_key, timeout=15)
            if status == 200 and isinstance(data, dict) and check_fn(data):
                print(f"{name} is ready!", flush=True)
                return
        except Exception:
            pass
        time.sleep(5)
    raise RuntimeError(f"Timed out waiting for {name} at {url}")


def provision(
    *,
    env: str,
    index_prefix: str,
    retention_days: int,
    es_url: str | None,
    kibana_url: str,
    api_key: str | None = None,
    spec_path: Path | None = None,
    wait: bool = False,
    set_default_data_view: bool = False,
) -> list[str]:
    """Apply ILM policy, ECS index template, Data View, and Kibana dashboards."""
    spec = load_dashboard_spec(spec_path)

    if es_url:
        es_base = es_url.rstrip("/")
        if wait:
            _wait_for_service(
                "Elasticsearch",
                f"{es_base}/_cluster/health",
                lambda d: d.get("status") in {"green", "yellow"},
                api_key=api_key,
            )
        _http_json(
            "PUT",
            f"{es_base}/_ilm/policy/{index_prefix}-{env}-policy",
            build_ilm_policy(retention_days=retention_days),
            api_key=api_key,
        )
        tpl = build_index_template(env=env, index_prefix=index_prefix, spec=spec)
        _http_json(
            "PUT",
            f"{es_base}/_index_template/{index_prefix}-{env}-template",
            tpl,
            api_key=api_key,
        )
        # Apply runtime fields (e.g. latency_s, pipeline.duration_s) retroactively to existing indices
        runtime_fields = tpl.get("template", {}).get("mappings", {}).get("runtime")
        if runtime_fields:
            try:
                _http_json(
                    "PUT",
                    f"{es_base}/{index_prefix}-{env}-*/_mapping",
                    {"runtime": runtime_fields},
                    api_key=api_key,
                )
            except urllib.error.HTTPError as exc:
                if exc.code != 404:
                    print(
                        f"Runtime mapping update note ({exc.code}): {exc.read().decode('utf-8', errors='replace')}",
                        flush=True,
                    )
        print(
            f"Configured ES ILM policy ({retention_days}d) & index template for {index_prefix}-{env}-*",
            flush=True,
        )

    kbn_base = kibana_url.rstrip("/")
    if wait:
        _wait_for_service(
            "Kibana",
            f"{kbn_base}/api/status",
            lambda d: d.get("status", {}).get("overall", {}).get("level")
            in {"available", "degraded"},
            api_key=api_key,
        )

    bundle = build_kibana_objects(env=env, index_prefix=index_prefix, spec=spec)
    dv = bundle["data_view"]
    try:
        _http_json(
            "POST",
            f"{kbn_base}/api/data_views/data_view",
            {"data_view": dv, "override": True},
            api_key=api_key,
            kbn_xsrf=True,
        )
        if set_default_data_view:
            _http_json(
                "POST",
                f"{kbn_base}/api/data_views/default",
                {"data_view_id": dv["id"], "force": True},
                api_key=api_key,
                kbn_xsrf=True,
            )
        print(f"Configured Kibana Data View: {dv['id']} ({dv['title']})", flush=True)
    except urllib.error.HTTPError as exc:
        print(
            f"Data view setup note ({exc.code}): {exc.read().decode('utf-8', errors='replace')}",
            flush=True,
        )

    all_objects = [
        *bundle["visualizations"],
        *bundle["saved_searches"],
        *bundle["dashboards"],
    ]
    for obj in all_objects:
        _http_json(
            "POST",
            f"{kbn_base}/api/saved_objects/{obj['type']}/{obj['id']}?overwrite=true",
            {"attributes": obj["attributes"], "references": obj["references"]},
            api_key=api_key,
            kbn_xsrf=True,
        )
        print(f"Provisioned Kibana {obj['type']}: {obj['id']}", flush=True)

    return [
        f"{kbn_base}/app/dashboards#/view/{dash['id']}"
        for dash in bundle["dashboards"]
    ]


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(
        description="Provision Caatch config-in-code ELK/Kibana dashboards for any environment."
    )
    parser.add_argument("--config", type=Path, default=DEFAULT_SPEC_PATH)
    parser.add_argument("--env", default=os.getenv("ENVIRONMENT", "dev"))
    parser.add_argument(
        "--index-prefix", default=os.getenv("INDEX_PREFIX", "caatch-logs")
    )
    parser.add_argument(
        "--retention-days", type=int, default=int(os.getenv("RETENTION_DAYS", "7"))
    )
    parser.add_argument("--es-url", default=os.getenv("ES_URL"))
    parser.add_argument("--kibana-url", default=os.getenv("KIBANA_URL"))
    parser.add_argument("--api-key", default=os.getenv("ELASTIC_API_KEY"))
    parser.add_argument(
        "--wait",
        action="store_true",
        help="Wait until Elasticsearch and Kibana health endpoints report ready.",
    )
    parser.add_argument(
        "--set-default-data-view",
        action="store_true",
        help="Mark the provisioned Data View as Kibana's default.",
    )
    parser.add_argument(
        "--export-json",
        type=Path,
        default=None,
        help="Write rendered ES template + Kibana Saved Objects JSON to a file instead of pushing.",
    )
    args = parser.parse_args(argv)

    spec = load_dashboard_spec(args.config)
    if args.export_json:
        payload = {
            "ilm_policy": build_ilm_policy(retention_days=args.retention_days),
            "index_template": build_index_template(
                env=args.env, index_prefix=args.index_prefix, spec=spec
            ),
            "kibana": build_kibana_objects(
                env=args.env, index_prefix=args.index_prefix, spec=spec
            ),
        }
        args.export_json.parent.mkdir(parents=True, exist_ok=True)
        args.export_json.write_text(json.dumps(payload, indent=2), encoding="utf-8")
        print(
            f"Exported config-in-code ELK bundle for env={args.env} -> {args.export_json}"
        )
        return 0

    if not args.kibana_url:
        print("Error: --kibana-url (or --export-json) is required", file=sys.stderr)
        return 2

    urls = provision(
        env=args.env,
        index_prefix=args.index_prefix,
        retention_days=args.retention_days,
        es_url=args.es_url,
        kibana_url=args.kibana_url,
        api_key=args.api_key,
        spec_path=args.config,
        wait=args.wait,
        set_default_data_view=args.set_default_data_view,
    )
    for url in urls:
        print(f"Kibana Dashboard ready: {url}", flush=True)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
