"""
Integration tests — Entity CRUD endpoints (authenticated writes + public reads).

Run with:
  pytest tests/integration/ -v
"""

import uuid

import requests

from tests.integration.conftest import BASE, make_isolated_session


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


class TestEntityCRUD:
    def test_unauthenticated_entity_write_returns_401(self):
        with make_isolated_session() as anon:
            resp = anon.post(
                f"{BASE}/api/persons", json={"name": "Unauthorized"}, timeout=10
            )
            assert resp.status_code == 401

    def test_create_person(self, admin_headers: dict[str, str]):
        data = _create_entity(
            admin_headers, "person", "Integration Person", description="A test person"
        )
        assert data["type"] == "person"
        assert data["name"] == "Integration Person"
        assert data["description"] == "A test person"
        assert "id" in data

    def test_create_organization(self, admin_headers: dict[str, str]):
        data = _create_entity(admin_headers, "organization", "Acme Ltd")
        assert data["type"] == "organization"

    def test_create_place(self, admin_headers: dict[str, str]):
        data = _create_entity(admin_headers, "place", "Warsaw")
        assert data["type"] == "place"

    def test_create_event(self, admin_headers: dict[str, str]):
        data = _create_entity(admin_headers, "event", "Tech Summit 2025")
        assert data["type"] == "event"

    def test_create_entity_minimal_fields(self, admin_headers: dict[str, str]):
        data = _create_entity(admin_headers, "person", "Minimal")
        assert data["description"] is None

    def test_read_entity_by_id(self, admin_headers: dict[str, str]):
        created = _create_entity(admin_headers, "person", "Read Me")
        resp = requests.get(f"{BASE}/api/persons/{created['id']}", timeout=10)
        assert resp.status_code == 200
        assert resp.json()["id"] == created["id"]

    def test_read_entity_not_found(self):
        resp = requests.get(f"{BASE}/api/persons/{uuid.uuid4()}", timeout=10)
        assert resp.status_code == 404

    def test_read_entity_invalid_uuid(self):
        resp = requests.get(f"{BASE}/api/persons/not-a-uuid", timeout=10)
        assert resp.status_code == 422

    def test_list_entities_returns_paginated_envelope(
        self, admin_headers: dict[str, str]
    ):
        _create_entity(admin_headers, "event", "Listed Event")
        resp = requests.get(f"{BASE}/api/events", timeout=10)
        assert resp.status_code == 200
        data = resp.json()
        assert "items" in data
        assert "total" in data
        assert data["total"] >= 1

    def test_update_entity(self, admin_headers: dict[str, str]):
        created = _create_entity(admin_headers, "person", "Old Name")
        update_payload = {"name": "New Name", "description": "Updated"}
        resp = requests.put(
            f"{BASE}/api/persons/{created['id']}",
            json=update_payload,
            headers=admin_headers,
            timeout=10,
        )
        assert resp.status_code == 200
        data = resp.json()
        assert data["name"] == "New Name"
        assert data["description"] == "Updated"

    def test_update_entity_not_found(self, admin_headers: dict[str, str]):
        resp = requests.put(
            f"{BASE}/api/persons/{uuid.uuid4()}",
            json={"name": "X"},
            headers=admin_headers,
            timeout=10,
        )
        assert resp.status_code == 404

    def test_delete_entity(self, admin_headers: dict[str, str]):
        created = _create_entity(admin_headers, "person", "Delete Me")
        del_resp = requests.delete(
            f"{BASE}/api/persons/{created['id']}", headers=admin_headers, timeout=10
        )
        assert del_resp.status_code == 200
        assert "deleted" in del_resp.json()["message"].lower()

        get_resp = requests.get(f"{BASE}/api/persons/{created['id']}", timeout=10)
        assert get_resp.status_code == 404

    def test_delete_entity_not_found(self, admin_headers: dict[str, str]):
        resp = requests.delete(
            f"{BASE}/api/persons/{uuid.uuid4()}", headers=admin_headers, timeout=10
        )
        assert resp.status_code == 404

    def test_delete_entity_cascades_connections(self, admin_headers: dict[str, str]):
        place = _create_entity(admin_headers, "place", "Cascade Place")
        person = _create_entity(admin_headers, "person", "Cascade Person")
        conn = _create_connection(
            admin_headers, person["id"], place["id"], "LOCATED_IN"
        )

        requests.delete(
            f"{BASE}/api/places/{place['id']}", headers=admin_headers, timeout=10
        ).raise_for_status()

        resp = requests.get(f"{BASE}/api/connections", timeout=10)
        conn_ids = [c["id"] for c in resp.json()["items"]]
        assert conn["id"] not in conn_ids
