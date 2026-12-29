"""Deterministic UUIDv5 and content-hashing helpers for idempotent ingestion."""

import hashlib
import json
import uuid
from datetime import datetime
from typing import Any

# Fixed namespace UUID for Caatch ingestion deterministic IDs
CAATCH_INGESTION_NAMESPACE = uuid.UUID("7f3b8c90-2d6a-4f19-9a4e-5c1f3d7a8b01")


def entity_uuid(source_name: str, external_id: str) -> str:
    """Return a deterministic UUIDv5 string for an upstream entity."""
    key = f"entity:{source_name.strip().lower()}:{external_id.strip()}"
    return str(uuid.uuid5(CAATCH_INGESTION_NAMESPACE, key))


def connection_uuid(
    source_id: str,
    target_id: str,
    label: str,
    start_time: datetime | None = None,
    end_time: datetime | None = None,
) -> str:
    """Return a deterministic UUIDv5 string for a typed connection."""
    start_key = start_time.isoformat() if start_time else ""
    end_key = end_time.isoformat() if end_time else ""
    key = f"connection:{source_id}:{label}:{target_id}:{start_key}:{end_key}"
    return str(uuid.uuid5(CAATCH_INGESTION_NAMESPACE, key))


def source_uuid(target_type: str, target_id: str, source_name: str, url: str) -> str:
    """Return a deterministic UUIDv5 string for a provenance source link."""
    key = f"source:{target_type}:{target_id}:{source_name}:{url.strip()}"
    return str(uuid.uuid5(CAATCH_INGESTION_NAMESPACE, key))


def content_hash(payload: dict[str, Any]) -> str:
    """Compute a stable SHA-256 hex digest for a JSON-serializable dict."""
    serialized = json.dumps(payload, sort_keys=True, default=str, ensure_ascii=False)
    return hashlib.sha256(serialized.encode("utf-8")).hexdigest()
