"""Persistent watermark state for incremental ingestion and incremental DB loading."""

import hashlib
import json
import os
from datetime import UTC, datetime
from pathlib import Path
from typing import Any
from urllib.parse import urlparse


def db_target_key(database_url: str) -> str:
    """Return a stable, credential-free identifier for a target database URL."""
    if database_url.startswith(("sqlite:///", "sqlite+aiosqlite:///")):
        path = database_url.split(":///", 1)[1]
        return f"sqlite:{Path(path).resolve()}"
    parsed = urlparse(database_url)
    host = parsed.hostname or "localhost"
    port = parsed.port or 5432
    dbname = parsed.path.lstrip("/") or "default"
    raw = f"{host}:{port}/{dbname}"
    digest = hashlib.sha256(raw.encode("utf-8")).hexdigest()[:12]
    return f"db:{raw}:{digest}"


class SyncStateStore:
    """JSON watermark store at `data/state/sync_state.json`."""

    def __init__(self, state_dir: Path) -> None:
        self.state_dir = state_dir
        self.path = state_dir / "sync_state.json"

    def _read(self) -> dict[str, Any]:
        if not self.path.exists():
            return {
                "sparql_watermarks": {},
                "gdelt_watermarks": {},
                "db_load_watermarks": {},
            }
        data: dict[str, Any] = json.loads(self.path.read_text(encoding="utf-8"))
        data.setdefault("sparql_watermarks", {})
        data.setdefault("gdelt_watermarks", {})
        data.setdefault("db_load_watermarks", {})
        return data

    def _write(self, data: dict[str, Any]) -> None:
        self.state_dir.mkdir(parents=True, exist_ok=True)
        tmp = self.path.with_suffix(".json.tmp")
        tmp.write_text(
            json.dumps(data, indent=2, sort_keys=True, ensure_ascii=False),
            encoding="utf-8",
        )
        os.replace(tmp, self.path)

    def get_sparql_watermark(self, seed_name: str) -> datetime | None:
        val = self._read()["sparql_watermarks"].get(seed_name)
        return datetime.fromisoformat(val) if isinstance(val, str) else None

    def set_sparql_watermark(
        self, seed_name: str, timestamp: datetime | None = None
    ) -> None:
        data = self._read()
        ts = (timestamp or datetime.now(UTC)).astimezone(UTC).isoformat()
        data["sparql_watermarks"][seed_name] = ts
        self._write(data)

    def get_gdelt_watermark(self, filter_key: str) -> str | None:
        val = self._read()["gdelt_watermarks"].get(filter_key)
        return str(val) if isinstance(val, str) and val else None

    def set_gdelt_watermark(self, filter_key: str, slice_timestamp: str) -> None:
        data = self._read()
        data["gdelt_watermarks"][filter_key] = slice_timestamp
        self._write(data)

    def get_db_load_watermark(self, database_url: str) -> datetime | None:
        key = db_target_key(database_url)
        val = self._read()["db_load_watermarks"].get(key)
        return datetime.fromisoformat(val) if isinstance(val, str) else None

    def set_db_load_watermark(
        self, database_url: str, timestamp: datetime | None = None
    ) -> None:
        data = self._read()
        key = db_target_key(database_url)
        ts = (timestamp or datetime.now(UTC)).astimezone(UTC).isoformat()
        data["db_load_watermarks"][key] = ts
        self._write(data)
