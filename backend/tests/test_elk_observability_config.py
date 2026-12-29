"""Validation & drift-guard tests for the config-in-code ELK/Kibana dashboards."""

from __future__ import annotations

import importlib.util
import json
from pathlib import Path
from typing import Any

REPO_ROOT = Path(__file__).resolve().parents[2]
OBS_DIR = REPO_ROOT / "observability" / "kibana"
HELM_OBS_DIR = REPO_ROOT / "k8s" / "files" / "observability"


def _load_provisioner_module() -> Any:
    spec = importlib.util.spec_from_file_location(
        "caatch_elk_provision_dashboards",
        OBS_DIR / "provision_dashboards.py",
    )
    assert spec is not None and spec.loader is not None
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


def test_helm_chart_elk_files_match_canonical_observability_config() -> None:
    """Prevent drift between `observability/kibana/` and Helm `k8s/files/observability/`."""
    for filename in ("dashboards.json", "provision_dashboards.py"):
        canonical = (OBS_DIR / filename).read_text(encoding="utf-8")
        chart_copy = (HELM_OBS_DIR / filename).read_text(encoding="utf-8")
        assert chart_copy == canonical, (
            f"Drift detected in {filename}: copy observability/kibana/{filename} "
            f"to k8s/files/observability/{filename}"
        )


def test_elk_index_template_and_kibana_objects_validate_cleanly() -> None:
    """Verify rendered ES mappings, Kibana visualizations, saved searches, and dashboard refs."""
    mod = _load_provisioner_module()

    for env, expected_replicas in (("dev", 0), ("prod", 1)):
        ilm = mod.build_ilm_policy(retention_days=14)
        assert ilm["policy"]["phases"]["delete"]["min_age"] == "14d"

        tpl = mod.build_index_template(env=env, index_prefix="caatch-logs")
        assert tpl["index_patterns"] == [f"caatch-logs-{env}-*"]
        assert tpl["template"]["settings"]["number_of_replicas"] == expected_replicas
        props = tpl["template"]["mappings"]["properties"]
        for required_field in (
            "@timestamp",
            "latency_ms",
            "http",
            "pipeline",
            "quality",
            "graph",
            "event",
            "service",
            "user",
            "error",
        ):
            assert required_field in props

        bundle = mod.build_kibana_objects(env=env, index_prefix="caatch-logs")
        dv = bundle["data_view"]
        assert dv["id"] == f"caatch-logs-{env}"
        assert dv["title"] == f"caatch-logs-{env}-*"
        assert "latency_s" in dv.get("runtimeFieldMap", {})
        assert "pipeline.duration_s" in dv.get("runtimeFieldMap", {})
        assert "latency_s" in dv.get("fieldFormats", {})
        assert "pipeline.duration_s" in dv.get("fieldFormats", {})

        vis_by_id = {v["id"]: v for v in bundle["visualizations"]}
        search_by_id = {s["id"]: s for s in bundle["saved_searches"]}
        assert len(vis_by_id) >= 8
        assert len(search_by_id) >= 2
        assert len(bundle["dashboards"]) >= 2

        # All duration visualizations & saved searches display seconds, not milliseconds
        for v in bundle["visualizations"]:
            assert " ms" not in v["attributes"]["title"].lower()
            assert "(ms)" not in v["attributes"]["title"].lower()
            vis_state_raw = v["attributes"]["visState"]
            assert '"latency_ms"' not in vis_state_raw
            assert '"pipeline.duration_ms"' not in vis_state_raw
        for s in bundle["saved_searches"]:
            cols = s["attributes"]["columns"]
            assert "latency_ms" not in cols
            assert "pipeline.duration_ms" not in cols

        # Every visualization and saved search has valid embedded JSON and valid index ref
        for obj in [*bundle["visualizations"], *bundle["saved_searches"]]:
            assert (
                "{env}" not in obj["id"] and "{ENV}" not in obj["attributes"]["title"]
            )
            search_src = json.loads(
                obj["attributes"]["kibanaSavedObjectMeta"]["searchSourceJSON"]
            )
            assert (
                search_src["indexRefName"]
                == "kibanaSavedObjectMeta.searchSourceJSON.index"
            )
            assert obj["references"] == [
                {
                    "name": "kibanaSavedObjectMeta.searchSourceJSON.index",
                    "type": "index-pattern",
                    "id": dv["id"],
                }
            ]
            if obj["type"] == "visualization":
                vis_state = json.loads(obj["attributes"]["visState"])
                assert vis_state["aggs"]

        # Every dashboard panel resolves cleanly to a declared reference & saved object
        dash_ids = {d["id"] for d in bundle["dashboards"]}
        assert f"caatch-observability-{env}" in dash_ids
        assert f"caatch-pipelines-{env}" in dash_ids
        assert f"caatch-pipeline-run-logs-{env}" in dash_ids
        assert f"caatch-vis-pipeline-outcomes-{env}" in vis_by_id
        assert f"caatch-vis-failed-pipelines-{env}" in vis_by_id
        assert f"caatch-vis-latest-pipeline-runs-{env}" in vis_by_id
        assert f"caatch-search-latest-pipeline-runs-{env}" in search_by_id
        assert f"caatch-search-pipeline-errors-{env}" in search_by_id

        for dash in bundle["dashboards"]:
            panels = json.loads(dash["attributes"]["panelsJSON"])
            options = json.loads(dash["attributes"]["optionsJSON"])
            assert panels and isinstance(options, dict)
            refs_by_name = {r["name"]: r for r in dash["references"]}
            for panel in panels:
                ref = refs_by_name.get(panel["panelRefName"])
                assert ref is not None, f"Broken panelRefName {panel['panelRefName']}"
                assert ref["type"] == panel["type"]
                if ref["type"] == "visualization":
                    assert ref["id"] in vis_by_id, f"Missing visualization {ref['id']}"
                elif ref["type"] == "search":
                    assert ref["id"] in search_by_id, (
                        f"Missing saved search {ref['id']}"
                    )
