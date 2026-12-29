"""
Integration tests — Users & Auth RBAC endpoints.

Prerequisites:
  - Backend running on port 8000 (e.g. via `./deploy.sh dev`)

Run with:
  pytest tests/integration/ -v
"""

import os
import uuid

import pytest
import requests
from requests.adapters import HTTPAdapter
from urllib3.util.retry import Retry

BASE = "http://localhost:8000"
ADMIN_EMAIL = os.getenv("INTEGRATION_ADMIN_EMAIL", "admin@caatch.app")
ADMIN_PASSWORD = os.getenv("INTEGRATION_ADMIN_PASSWORD", "CaatchAdmin2026")
TEST_PASSWORD = "IntegrationPass2026"


def _retry_session() -> requests.Session:
    """Create a fresh isolated Session with connection-retry resilience for port-forward."""
    sess = requests.Session()
    retry = Retry(connect=5, read=3, backoff_factor=0.4, allowed_methods=False)
    sess.mount("http://", HTTPAdapter(max_retries=retry))
    sess.mount("https://", HTTPAdapter(max_retries=retry))
    return sess


@pytest.fixture(scope="module")
def admin_headers() -> dict[str, str]:
    """Authenticate as the dev bootstrap administrator and return Bearer auth headers."""
    # Use a dedicated session so cookies don't leak into unauthenticated tests.
    with _retry_session() as sess:
        resp = sess.post(
            f"{BASE}/api/auth/login",
            json={"email": ADMIN_EMAIL, "password": ADMIN_PASSWORD},
            timeout=10,
        )
        assert resp.status_code == 200, (
            f"Admin login failed ({resp.status_code}): {resp.text}"
        )
        token = resp.json()["access_token"]
        return {"Authorization": f"Bearer {token}"}


class TestUsers:
    def test_unauthenticated_users_access_returns_401(self):
        with _retry_session() as anon:
            resp = anon.get(f"{BASE}/api/users", timeout=10)
            assert resp.status_code == 401

    def test_create_user(self, admin_headers: dict[str, str]):
        unique_email = f"user-{uuid.uuid4()}@test.com"
        resp = requests.post(
            f"{BASE}/api/users",
            json={
                "name": "Test User",
                "email": unique_email,
                "password": TEST_PASSWORD,
            },
            headers=admin_headers,
            timeout=10,
        )
        assert resp.status_code == 200
        data = resp.json()
        assert data["name"] == "Test User"
        assert data["email"] == unique_email
        assert data["role"] == "user"
        assert "id" in data
        assert "password_hash" not in data

    def test_create_duplicate_user_email_returns_400(
        self, admin_headers: dict[str, str]
    ):
        unique_email = f"dup-{uuid.uuid4()}@test.com"
        requests.post(
            f"{BASE}/api/users",
            json={
                "name": "First",
                "email": unique_email,
                "password": TEST_PASSWORD,
            },
            headers=admin_headers,
            timeout=10,
        ).raise_for_status()
        resp = requests.post(
            f"{BASE}/api/users",
            json={
                "name": "Second",
                "email": unique_email,
                "password": TEST_PASSWORD,
            },
            headers=admin_headers,
            timeout=10,
        )
        assert resp.status_code == 400
        assert "Email already exists" in resp.json()["detail"]

    def test_list_users(self, admin_headers: dict[str, str]):
        unique_email = f"list-{uuid.uuid4()}@test.com"
        requests.post(
            f"{BASE}/api/users",
            json={
                "name": "Listed User",
                "email": unique_email,
                "password": TEST_PASSWORD,
            },
            headers=admin_headers,
            timeout=10,
        ).raise_for_status()
        resp = requests.get(f"{BASE}/api/users", headers=admin_headers, timeout=10)
        assert resp.status_code == 200
        assert isinstance(resp.json(), list)
        emails = [u["email"] for u in resp.json()]
        assert unique_email in emails
