"""
Integration tests — Person Historical Timeline endpoint (granularity & infinite-scroll cursor).

Run with:
  pytest tests/integration/test_person_timeline.py -v
"""

import uuid

import requests

from tests.integration.conftest import BASE


def _post(path: str, payload: dict, headers: dict[str, str]) -> dict:
    resp = requests.post(f"{BASE}{path}", json=payload, headers=headers, timeout=10)
    resp.raise_for_status()
    return resp.json()


class TestPersonTimeline:
    def test_timeline_granularity_and_cursor_pagination(
        self, admin_headers: dict[str, str]
    ):
        person = _post(
            "/api/persons",
            {"name": f"Timeline Smoke {uuid.uuid4().hex[:8]}", "country_code": "PL"},
            admin_headers,
        )
        created_ids = [person["id"]]
        try:
            ev1 = _post(
                "/api/events",
                {
                    "name": "Warsaw Constitutional Summit",
                    "description": "Major constitutional debate in Warsaw.",
                    "occurred_at": "2024-05-21T10:00:00",
                    "country_code": "PL",
                },
                admin_headers,
            )
            ev2 = _post(
                "/api/events",
                {
                    "name": "Gdansk Maritime Agreement",
                    "description": "Regional Baltic port expansion agreement.",
                    "occurred_at": "2024-05-05T10:00:00",
                    "country_code": "PL",
                },
                admin_headers,
            )
            ev3 = _post(
                "/api/events",
                {
                    "name": "Krakow Historical Assembly",
                    "description": "Annual historical assembly in Krakow.",
                    "occurred_at": "2018-11-11T10:00:00",
                    "country_code": "PL",
                },
                admin_headers,
            )
            created_ids.extend([ev1["id"], ev2["id"], ev3["id"]])

            for ev in (ev1, ev2, ev3):
                _post(
                    "/api/connections",
                    {
                        "source_id": person["id"],
                        "target_id": ev["id"],
                        "label": "ATTENDED",
                    },
                    admin_headers,
                )

            # Monthly: page 1 with limit=1 -> May 2024 + cursor to load Nov 2018
            r1 = requests.get(
                f"{BASE}/api/persons/{person['id']}/timeline",
                params={"granularity": "monthly", "limit": 1},
                timeout=10,
            )
            assert r1.status_code == 200
            d1 = r1.json()
            assert d1["granularity"] == "monthly"
            assert d1["total_buckets"] == 2
            assert d1["has_more"] is True
            assert d1["next_before"] == "2024-05-01"
            assert len(d1["buckets"]) == 1
            assert d1["buckets"][0]["bucket_key"] == "2024-05-01"
            assert d1["buckets"][0]["bucket_label"] == "May 2024"

            # Cursor page 2 -> Nov 2018
            r2 = requests.get(
                f"{BASE}/api/persons/{person['id']}/timeline",
                params={
                    "granularity": "monthly",
                    "limit": 5,
                    "before": d1["next_before"],
                },
                timeout=10,
            )
            assert r2.status_code == 200
            d2 = r2.json()
            assert d2["has_more"] is False
            assert len(d2["buckets"]) == 1
            assert d2["buckets"][0]["bucket_key"] == "2018-11-01"
            assert d2["buckets"][0]["bucket_label"] == "November 2018"

            # Weekly & Daily split the two May 2024 events into distinct buckets
            for gran in ("weekly", "daily"):
                rg = requests.get(
                    f"{BASE}/api/persons/{person['id']}/timeline",
                    params={"granularity": gran, "limit": 10},
                    timeout=10,
                )
                assert rg.status_code == 200
                dg = rg.json()
                assert dg["granularity"] == gran
                assert dg["total_buckets"] == 3
                assert len(dg["buckets"]) == 3
        finally:
            for eid in reversed(created_ids):
                kind = "persons" if eid == person["id"] else "events"
                requests.delete(
                    f"{BASE}/api/{kind}/{eid}", headers=admin_headers, timeout=10
                )

    def test_timeline_unknown_person_returns_404(self):
        resp = requests.get(
            f"{BASE}/api/persons/{uuid.uuid4()}/timeline",
            params={"granularity": "monthly"},
            timeout=10,
        )
        assert resp.status_code == 404
