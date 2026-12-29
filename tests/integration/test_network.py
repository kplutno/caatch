"""
Integration tests — Graph and ego-network endpoints.

Run with:
  pytest tests/integration/ -v
"""

import uuid

import requests

from tests.integration.conftest import BASE


def _create_entity(
    headers: dict[str, str], entity_type: str, name: str, **kwargs
) -> dict:
    type_plurals = {
        "person": "persons",
        "event": "events",
        "place": "places",
        "organization": "organizations",
    }
    plural = type_plurals[entity_type]
    payload = {"name": name, **kwargs}
    resp = requests.post(
        f"{BASE}/api/{plural}", json=payload, headers=headers, timeout=10
    )
    resp.raise_for_status()
    return resp.json()


def _create_connection(
    headers: dict[str, str], source_id: str, target_id: str, label: str, **kwargs
) -> dict:
    payload = {"source_id": source_id, "target_id": target_id, "label": label, **kwargs}
    resp = requests.post(
        f"{BASE}/api/connections", json=payload, headers=headers, timeout=10
    )
    resp.raise_for_status()
    return resp.json()


class TestEgoNetwork:
    def test_network_of_nonexistent_entity_returns_404(self):
        resp = requests.get(f"{BASE}/api/entities/{uuid.uuid4()}/network", timeout=10)
        assert resp.status_code == 404

    def test_isolated_entity_network(self, admin_headers: dict[str, str]):
        entity = _create_entity(admin_headers, "person", "Isolated")
        resp = requests.get(
            f"{BASE}/api/entities/{entity['id']}/network?depth=1", timeout=10
        )
        assert resp.status_code == 200
        data = resp.json()
        assert len(data["nodes"]) == 1
        assert data["nodes"][0]["id"] == entity["id"]
        assert data["edges"] == []

    def test_direct_neighbour_at_depth_1(self, admin_headers: dict[str, str]):
        person = _create_entity(admin_headers, "person", "Net Person")
        place = _create_entity(admin_headers, "place", "Net Place")
        _create_connection(admin_headers, person["id"], place["id"], "LOCATED_IN")

        resp = requests.get(
            f"{BASE}/api/entities/{person['id']}/network?depth=1", timeout=10
        )
        data = resp.json()
        node_ids = [n["id"] for n in data["nodes"]]
        assert person["id"] in node_ids
        assert place["id"] in node_ids
        assert len(data["edges"]) == 1

    def test_depth_limits_traversal(self, admin_headers: dict[str, str]):
        p = _create_entity(admin_headers, "person", "Depth Person")
        org = _create_entity(admin_headers, "organization", "Depth Org")
        place = _create_entity(admin_headers, "place", "Depth Place")
        _create_connection(admin_headers, p["id"], org["id"], "MEMBER_OF")
        _create_connection(admin_headers, org["id"], place["id"], "LOCATED_IN")

        resp_d1 = requests.get(
            f"{BASE}/api/entities/{p['id']}/network?depth=1", timeout=10
        )
        node_ids_d1 = [n["id"] for n in resp_d1.json()["nodes"]]
        assert p["id"] in node_ids_d1
        assert org["id"] in node_ids_d1
        assert place["id"] not in node_ids_d1

    def test_depth_2_reaches_two_hops(self, admin_headers: dict[str, str]):
        p = _create_entity(admin_headers, "person", "Depth2 Person")
        org = _create_entity(admin_headers, "organization", "Depth2 Org")
        place = _create_entity(admin_headers, "place", "Depth2 Place")
        _create_connection(admin_headers, p["id"], org["id"], "MEMBER_OF")
        _create_connection(admin_headers, org["id"], place["id"], "LOCATED_IN")

        resp_d2 = requests.get(
            f"{BASE}/api/entities/{p['id']}/network?depth=2", timeout=10
        )
        node_ids_d2 = [n["id"] for n in resp_d2.json()["nodes"]]
        assert p["id"] in node_ids_d2
        assert org["id"] in node_ids_d2
        assert place["id"] in node_ids_d2

    def test_bidirectional_traversal(self, admin_headers: dict[str, str]):
        a = _create_entity(admin_headers, "organization", "BidirA")
        b = _create_entity(admin_headers, "person", "BidirB")
        _create_connection(admin_headers, b["id"], a["id"], "MEMBER_OF")

        resp = requests.get(
            f"{BASE}/api/entities/{a['id']}/network?depth=1", timeout=10
        )
        node_ids = [n["id"] for n in resp.json()["nodes"]]
        assert b["id"] in node_ids

    def test_network_edges_are_subset_of_nodes(self, admin_headers: dict[str, str]):
        p = _create_entity(admin_headers, "person", "Edge Person")
        pl = _create_entity(admin_headers, "place", "Edge Place")
        _create_connection(admin_headers, p["id"], pl["id"], "LOCATED_IN")

        resp = requests.get(
            f"{BASE}/api/entities/{p['id']}/network?depth=2", timeout=10
        )
        data = resp.json()
        node_ids = {n["id"] for n in data["nodes"]}
        for edge in data["edges"]:
            assert edge["source_id"] in node_ids
            assert edge["target_id"] in node_ids

    def test_larger_network(self, admin_headers: dict[str, str]):
        hub = _create_entity(admin_headers, "organization", "Hub Org")
        members = [
            _create_entity(admin_headers, "person", f"Member {i}") for i in range(4)
        ]
        for m in members:
            _create_connection(admin_headers, m["id"], hub["id"], "MEMBER_OF")

        resp = requests.get(
            f"{BASE}/api/entities/{hub['id']}/network?depth=1", timeout=10
        )
        data = resp.json()
        node_ids = [n["id"] for n in data["nodes"]]
        assert hub["id"] in node_ids
        for m in members:
            assert m["id"] in node_ids
        assert len(data["edges"]) >= 4
