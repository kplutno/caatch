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
                "pending_backfills": [],
                "run_status": {},
            }
        data: dict[str, Any] = json.loads(self.path.read_text(encoding="utf-8"))
        data.setdefault("sparql_watermarks", {})
        data.setdefault("gdelt_watermarks", {})
        data.setdefault("db_load_watermarks", {})
        data.setdefault("pending_backfills", [])
        data.setdefault("run_status", {})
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

    # ── Failed-window backfill ledger & run health ────────────────────────────

    def record_pending_backfill(
        self,
        *,
        source: str,
        filter_key: str,
        window_start: str,
        window_end: str,
        error: str,
    ) -> str:
        """Persist a failed or missed ingestion time window for automatic backfill."""
        data = self._read()
        windows: list[dict[str, Any]] = data["pending_backfills"]
        window_id = f"{source}:{filter_key}:{window_start}:{window_end}"
        now_iso = datetime.now(UTC).isoformat()
        for existing in windows:
            if existing.get("id") == window_id:
                existing["attempts"] = int(existing.get("attempts", 0)) + 1
                existing["last_error"] = error[:300]
                existing["updated_at"] = now_iso
                self._write(data)
                return window_id
        windows.append(
            {
                "id": window_id,
                "source": source,
                "filter_key": filter_key,
                "window_start": window_start,
                "window_end": window_end,
                "attempts": 1,
                "last_error": error[:300],
                "created_at": now_iso,
                "updated_at": now_iso,
            }
        )
        self._write(data)
        return window_id

    def list_pending_backfills(
        self, *, source: str | None = None, filter_key: str | None = None
    ) -> list[dict[str, Any]]:
        """Return queued failed/missed windows ordered oldest-first."""
        windows: list[dict[str, Any]] = self._read()["pending_backfills"]
        out = [
            w
            for w in windows
            if (source is None or w.get("source") == source)
            and (filter_key is None or w.get("filter_key") == filter_key)
        ]
        out.sort(key=lambda w: str(w.get("window_start", "")))
        return out

    def remove_pending_backfill(self, window_id: str) -> None:
        data = self._read()
        data["pending_backfills"] = [
            w for w in data["pending_backfills"] if w.get("id") != window_id
        ]
        self._write(data)

    def record_run_outcome(
        self,
        job_key: str,
        *,
        success: bool,
        error: str | None = None,
    ) -> None:
        data = self._read()
        now_iso = datetime.now(UTC).isoformat()
        status = data["run_status"].get(job_key, {})
        status["last_attempt_at"] = now_iso
        if success:
            status["last_success_at"] = now_iso
            status["consecutive_failures"] = 0
            status["last_error"] = None
        else:
            status["consecutive_failures"] = (
                int(status.get("consecutive_failures", 0)) + 1
            )
            status["last_error"] = (error or "unknown error")[:300]
        data["run_status"][job_key] = status
        self._write(data)
