"""
Integration tests — Admin page (SSR HTML + all admin & pipeline API endpoints + RBAC + latency SLA).

Verifies that `/admin` renders cleanly and every API powering Data Health, Human Feedback,
and Pipelines & Evaluations responds quickly with valid payloads so admin regressions are
caught immediately in presubmits.

Run with:
  pytest tests/integration/test_admin.py -v
"""

import os
import time
import uuid

import requests

from tests.integration.conftest import BASE, make_isolated_session

FRONTEND_BASE = os.getenv("INTEGRATION_FRONTEND_URL", "http://localhost:3000")


class TestAdminPageAndApis:
    def test_admin_frontend_page_loads_cleanly(self):
        resp = requests.get(f"{FRONTEND_BASE}/admin", timeout=15)
        assert resp.status_code == 200
        html = resp.text
        assert "Admin" in html
        assert "__next_error__" not in html
        assert "Application error" not in html

    def test_admin_endpoints_reject_unauthenticated_requests(self):
        with make_isolated_session() as anon:
            for path in (
                "/api/admin/overview",
                "/api/admin/missing-bios?page=1&page_size=8",
                "/api/admin/duplicate-people?status=pending&page=1&page_size=6",
                "/api/admin/media-outlets?visibility=all&page=1&page_size=15",
                "/api/admin/geo-scopes",
                "/api/admin/weight-policies",
                "/api/system/pipelines/catalog",
            ):
                resp = anon.get(f"{BASE}{path}", timeout=10)
                assert resp.status_code == 401, (
                    f"Expected 401 on {path}, got {resp.status_code}"
                )

    def test_admin_overview_loads_fast_with_valid_schema(
        self, admin_headers: dict[str, str]
    ):
        t0 = time.perf_counter()
        resp = requests.get(
            f"{BASE}/api/admin/overview", headers=admin_headers, timeout=15
        )
        elapsed_s = time.perf_counter() - t0
        assert resp.status_code == 200
        assert elapsed_s < 5.0, (
            f"GET /api/admin/overview took {elapsed_s:.2f}s (expected <5s via projection)"
        )
        data = resp.json()
        assert "graph" in data
        assert "entities_by_type" in data["graph"]
        for etype in ("person", "event", "organization", "place", "publication"):
            assert etype in data["graph"]["entities_by_type"]
        assert "media_distribution" in data
        assert "recent_runs" in data

    def test_admin_human_feedback_tabs_and_media_crud_work(
        self, admin_headers: dict[str, str]
    ):
        # 1. Fast missing biographies sorted by most linked
        bios_resp = requests.get(
            f"{BASE}/api/admin/missing-bios",
            params={"page": 1, "page_size": 8},
            headers=admin_headers,
            timeout=10,
        )
        assert bios_resp.status_code == 200
        bios = bios_resp.json()
        assert isinstance(bios["items"], list)
        assert bios["page"] == 1
        assert bios["page_size"] == 8

        # 2. Duplicate people candidates
        dup_resp = requests.get(
            f"{BASE}/api/admin/duplicate-people",
            params={"status": "pending", "page": 1, "page_size": 6},
            headers=admin_headers,
            timeout=10,
        )
        assert dup_resp.status_code == 200
        dups = dup_resp.json()
        assert isinstance(dups["items"], list)
        assert "total" in dups

        # 3. Media outlets pagination + upsert/patch round-trip
        media_resp = requests.get(
            f"{BASE}/api/admin/media-outlets",
            params={"visibility": "all", "page": 1, "page_size": 15},
            headers=admin_headers,
            timeout=10,
        )
        assert media_resp.status_code == 200
        media = media_resp.json()
        assert isinstance(media["items"], list)
        assert set(media["counts"].keys()) == {"all", "unrated", "visible", "filtered"}

        test_domain = f"integ-{uuid.uuid4().hex[:10]}.example.org"
        put_resp = requests.put(
            f"{BASE}/api/admin/media-outlets",
            json={
                "domain": test_domain,
                "name": "Integration Test Outlet",
                "country_code": "PL",
                "political_leaning": "center",
                "leaning_score": 0.0,
                "reliability_tier": "high",
                "reliability_score": 0.9,
                "is_filtered_out": False,
            },
            headers=admin_headers,
            timeout=10,
        )
        assert put_resp.status_code == 200
        assert put_resp.json()["outlet"]["domain"] == test_domain
        assert put_resp.json()["outlet"]["human_verified"] is True

        patch_hide = requests.patch(
            f"{BASE}/api/admin/media-outlets/{test_domain}",
            json={"is_visible": False},
            headers=admin_headers,
            timeout=10,
        )
        assert patch_hide.status_code == 200
        assert patch_hide.json()["outlet"]["is_visible"] is False
        assert patch_hide.json()["outlet"]["is_filtered_out"] is True
        assert patch_hide.json()["outlet"]["visibility_reason"]

        # Verify toggling back from Filtered out -> Visible works cleanly!
        patch_show = requests.patch(
            f"{BASE}/api/admin/media-outlets/{test_domain}",
            json={"is_visible": True},
            headers=admin_headers,
            timeout=10,
        )
        assert patch_show.status_code == 200
        assert patch_show.json()["outlet"]["is_visible"] is True
        assert patch_show.json()["outlet"]["is_filtered_out"] is False

    def test_admin_reference_configs_and_pipelines_catalog(
        self, admin_headers: dict[str, str]
    ):
        # Editable DB-backed reference configs
        scopes_resp = requests.get(
            f"{BASE}/api/admin/geo-scopes", headers=admin_headers, timeout=10
        )
        assert scopes_resp.status_code == 200
        assert isinstance(scopes_resp.json()["items"], list)

        policies_resp = requests.get(
            f"{BASE}/api/admin/weight-policies", headers=admin_headers, timeout=10
        )
        assert policies_resp.status_code == 200
        assert isinstance(policies_resp.json()["items"], list)

        # Pipelines & Evaluations catalog (4 consolidated CronJobs, zero API triggers)
        cat_resp = requests.get(
            f"{BASE}/api/system/pipelines/catalog", headers=admin_headers, timeout=10
        )
        assert cat_resp.status_code == 200
        items = cat_resp.json()["items"]
        names = {item["pipeline_name"] for item in items}
        for expected in (
            "projections",
            "live_sync",
            "graph_maintenance",
            "quality_backup",
        ):
            assert expected in names
        assert all(item["trigger_endpoint"] is None for item in items)

        # On-demand last 5 runs endpoint
        runs_resp = requests.get(
            f"{BASE}/api/system/pipelines/projections/runs",
            params={"limit": 5},
            headers=admin_headers,
            timeout=10,
        )
        assert runs_resp.status_code == 200
        runs = runs_resp.json()["items"]
        assert isinstance(runs, list)
        assert len(runs) <= 5

        # Dead admin routes remain removed
        assert (
            requests.get(
                f"{BASE}/api/admin/feedback", headers=admin_headers, timeout=10
            ).status_code
            == 404
        )
        assert (
            requests.get(
                f"{BASE}/api/admin/hitl-queue", headers=admin_headers, timeout=10
            ).status_code
            == 404
        )
