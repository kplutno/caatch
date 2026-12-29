"""Security hygiene guards: zero committed secrets & hardened Helm chart manifests."""

import re
from pathlib import Path

from app.init_db import _SAFE_DB_NAME_RE, _redact_db_url

REPO_ROOT = Path(__file__).resolve().parents[2]
K8S_DIR = REPO_ROOT / "k8s"

_SECRET_YAML_KEY_RE = re.compile(
    r"^\s*(?:jwtSecret|internalServiceToken|bootstrapAdminPassword|password)\s*:\s*['\"]?([^'\"#\s]+)['\"]?\s*$",
    re.MULTILINE,
)


def test_no_hardcoded_secrets_committed_in_helm_values_or_scripts() -> None:
    """Ensure Helm values files, deploy.sh, and security.py contain zero committed secrets."""
    for values_name in (
        "values.yaml",
        "values-dev.yaml",
        "values-staging.yaml",
        "values-prod.yaml",
        "values-dev.local.yaml.example",
    ):
        path = K8S_DIR / values_name
        content = path.read_text(encoding="utf-8")
        matches = _SECRET_YAML_KEY_RE.findall(content)
        assert not matches, f"Non-empty secret value found in {path}: {matches}"

    deploy_sh = (REPO_ROOT / "deploy.sh").read_text(encoding="utf-8")
    assert "X-Internal-Service-Token: caatch-" not in deploy_sh
    assert "/api/system/jobs/" not in deploy_sh

    security_py = (
        REPO_ROOT / "backend" / "app" / "services" / "security.py"
    ).read_text(encoding="utf-8")
    assert "change-in-prod" not in security_py
    assert "INTERNAL_SERVICE_TOKEN" not in security_py
    assert "X-Internal-Service-Token" not in security_py
    assert "secrets.token_bytes" in security_py


def test_helm_templates_use_secret_key_ref_and_hardening_controls() -> None:
    """Verify Helm templates avoid plaintext secret env vars and enforce container hardening."""
    backend_tpl = (K8S_DIR / "templates" / "backend.yaml").read_text(encoding="utf-8")
    frontend_tpl = (K8S_DIR / "templates" / "frontend.yaml").read_text(encoding="utf-8")
    cron_tpl = (K8S_DIR / "templates" / "pipelines-cronjob.yaml").read_text(
        encoding="utf-8"
    )
    secret_tpl = (K8S_DIR / "templates" / "secret.yaml").read_text(encoding="utf-8")
    pdb_tpl = (K8S_DIR / "templates" / "pdb.yaml").read_text(encoding="utf-8")
    netpol_tpl = (K8S_DIR / "templates" / "networkpolicy.yaml").read_text(
        encoding="utf-8"
    )

    assert "secretKeyRef:" in backend_tpl
    assert ".Values.backend.auth.jwtSecret" not in backend_tpl
    assert "INTERNAL_SERVICE_TOKEN" not in backend_tpl
    assert ".Values.backend.auth.bootstrapAdminPassword" not in backend_tpl
    assert "secretKeyRef:" in cron_tpl
    assert 'lookup "v1" "Secret"' in secret_tpl

    for tpl in (backend_tpl, frontend_tpl):
        assert "runAsNonRoot: true" in tpl
        assert "allowPrivilegeEscalation: false" in tpl
        assert "automountServiceAccountToken: false" in tpl
        assert "readinessProbe:" in tpl
        assert "livenessProbe:" in tpl
        assert "resources:" in tpl

    assert "PodDisruptionBudget" in pdb_tpl
    assert "NetworkPolicy" in netpol_tpl


def test_init_db_rejects_unsafe_database_names_and_redacts_passwords() -> None:
    """Ensure DB bootstrap script prevents SQL identifier injection and password leaks."""
    assert _SAFE_DB_NAME_RE.match("caatch")
    assert _SAFE_DB_NAME_RE.match("caatch_prod_01")
    assert not _SAFE_DB_NAME_RE.match('caatch"; DROP DATABASE caatch; --')
    assert not _SAFE_DB_NAME_RE.match("123bad")

    redacted = _redact_db_url(
        "cockroachdb+asyncpg://admin:SuperSecretPass@db.internal:26257/caatch"
    )
    assert "SuperSecretPass" not in redacted
    assert "admin:***@db.internal:26257/caatch" in redacted
