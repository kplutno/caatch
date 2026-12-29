"""
conftest.py — Integration test session configuration & cluster-secret auth helpers.

kubectl port-forward is prone to dropping TCP connections under concurrent
load (RemoteDisconnected / ConnectionAborted errors).  This conftest patches
the module-level ``requests.get / post / put / delete`` helpers to use a
shared Session backed by an HTTPAdapter that transparently retries on
connection-level failures, and provides secret-free auth helpers reading
credentials from environment variables or the Kubernetes Secret ``caatch-secrets``.
"""

import base64
import os
import subprocess

import pytest
import requests
from requests.adapters import HTTPAdapter
from urllib3.util.retry import Retry

BASE = os.getenv("INTEGRATION_BASE_URL", "http://localhost:8000")
ADMIN_EMAIL = os.getenv("INTEGRATION_ADMIN_EMAIL", "admin@caatch.app")

# ── Retry-capable session ──────────────────────────────────────────────────
_retry = Retry(
    connect=5,
    read=3,
    backoff_factor=0.4,
    allowed_methods=False,
)
_session = requests.Session()
_session.mount("http://", HTTPAdapter(max_retries=_retry))
_session.mount("https://", HTTPAdapter(max_retries=_retry))

requests.get = _session.get  # type: ignore[method-assign]
requests.post = _session.post  # type: ignore[method-assign]
requests.put = _session.put  # type: ignore[method-assign]
requests.delete = _session.delete  # type: ignore[method-assign]
requests.patch = _session.patch  # type: ignore[method-assign]
requests.head = _session.head  # type: ignore[method-assign]
requests.options = _session.options  # type: ignore[method-assign]


def make_isolated_session() -> requests.Session:
    """Create a fresh isolated Session (no shared cookies) with retry resilience."""
    sess = requests.Session()
    retry = Retry(connect=5, read=3, backoff_factor=0.4, allowed_methods=False)
    sess.mount("http://", HTTPAdapter(max_retries=retry))
    sess.mount("https://", HTTPAdapter(max_retries=retry))
    return sess


def _read_k8s_secret_key(key: str) -> str:
    """Best-effort local helper to read a key from K8s Secret `caatch-secrets`."""
    try:
        out = subprocess.check_output(
            [
                "kubectl",
                "get",
                "secret",
                "caatch-secrets",
                "-o",
                f"jsonpath={{.data.{key}}}",
            ],
            stderr=subprocess.DEVNULL,
            timeout=5,
        ).decode("utf-8").strip()
        if out:
            return base64.b64decode(out).decode("utf-8").strip()
    except Exception:  # noqa: BLE001
        return ""
    return ""


def get_admin_auth_headers() -> dict[str, str]:
    """Authenticate via admin login or cluster secret token without hardcoded passwords."""
    admin_password = os.getenv("INTEGRATION_ADMIN_PASSWORD", "").strip()
    if not admin_password:
        admin_password = _read_k8s_secret_key("bootstrap-admin-password")
    if admin_password:
        with make_isolated_session() as sess:
            resp = sess.post(
                f"{BASE}/api/auth/login",
                json={"email": ADMIN_EMAIL, "password": admin_password},
                timeout=10,
            )
            if resp.status_code == 200:
                return {"Authorization": f"Bearer {resp.json()['access_token']}"}

    internal_tok = os.getenv("INTERNAL_SERVICE_TOKEN", "").strip()
    if not internal_tok:
        internal_tok = _read_k8s_secret_key("internal-service-token")
    if internal_tok:
        return {"X-Internal-Service-Token": internal_tok}

    raise RuntimeError(
        "Unable to authenticate integration tests: set INTEGRATION_ADMIN_PASSWORD "
        "or INTERNAL_SERVICE_TOKEN (or ensure K8s secret `caatch-secrets` is accessible)."
    )


@pytest.fixture(scope="session")
def admin_headers() -> dict[str, str]:
    """Session-scoped admin authentication headers for mutating integration endpoints."""
    return get_admin_auth_headers()
