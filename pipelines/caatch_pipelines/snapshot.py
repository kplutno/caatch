"""Versioned full-database disk snapshots (Parquet / JSONL.gz) & reproducible DB restore.

Stores immutable, checksummed snapshots under `<data_dir>/snapshots/<version>/`:
  - `manifest.json` (version ID, UTC timestamp, format, Alembic schema revision,
    source pipeline, parent_version lineage, per-table row counts, byte sizes & SHA-256)
  - `<table_name>.parquet` (Zstd-compressed columnar Parquet) OR `<table_name>.jsonl.gz`
  - `<data_dir>/snapshots/LATEST` (pointer to newest version ID)
  - `<data_dir>/snapshots/index.json` (append-ordered catalog of all versions on disk)

Security default: the `user` table (password hashes/PII) is excluded unless explicitly
requested with `include_users=True`.
"""

from __future__ import annotations

import asyncio
import gzip
import hashlib
import json
import os
import random
import shutil
import sqlite3
import time
import uuid
from collections.abc import Sequence
from dataclasses import asdict, dataclass, field
from datetime import UTC, datetime
from pathlib import Path
from typing import Any, Literal

import asyncpg
import polars as pl

DiskFormat = Literal["parquet", "jsonl"]
SUPPORTED_DISK_FORMATS: tuple[str, ...] = ("parquet", "jsonl")
SNAPSHOT_SCHEMA_VERSION = "caatch.snapshot.v1"


@dataclass(frozen=True)
class ColumnSpec:
    """Typed column descriptor bridging CockroachDB/Postgres, SQLite, and Polars."""

    name: str
    kind: Literal["uuid", "str", "int", "float", "bool", "datetime"]
    nullable: bool = True

    @property
    def pg_array_type(self) -> str:
        return {
            "uuid": "uuid[]",
            "str": "text[]",
            "int": "int8[]",
            "float": "float8[]",
            "bool": "bool[]",
            "datetime": "timestamp[]",
        }[self.kind]

    @property
    def polars_dtype(self) -> pl.DataType:
        return {
            "uuid": pl.Utf8(),
            "str": pl.Utf8(),
            "int": pl.Int64(),
            "float": pl.Float64(),
            "bool": pl.Boolean(),
            "datetime": pl.Datetime("us"),
        }[self.kind]


@dataclass(frozen=True)
class SnapshotTableSpec:
    """Table ordering, primary key, and column schema for full-graph snapshot/restore."""

    name: str
    primary_keys: tuple[str, ...]
    columns: tuple[ColumnSpec, ...]
    keyset_col: str | None = None
    self_fk_col: str | None = None
    sensitive: bool = False

    def polars_schema(self) -> dict[str, pl.DataType]:
        return {c.name: c.polars_dtype for c in self.columns}

    def column_names(self) -> list[str]:
        return [c.name for c in self.columns]


# Ordered in strict FK-safe restore order (parents before children)
SNAPSHOT_TABLE_SPECS: tuple[SnapshotTableSpec, ...] = (
    SnapshotTableSpec(
        name="entity",
        primary_keys=("id",),
        keyset_col="id",
        self_fk_col="parent_event_id",
        columns=(
            ColumnSpec("id", "uuid", nullable=False),
            ColumnSpec("type", "str", nullable=False),
            ColumnSpec("external_id", "str"),
            ColumnSpec("name", "str", nullable=False),
            ColumnSpec("description", "str"),
            ColumnSpec("occurred_at", "datetime"),
            ColumnSpec("ended_at", "datetime"),
            ColumnSpec("ingested_at", "datetime"),
            ColumnSpec("origin", "str", nullable=False),
            ColumnSpec("connection_count", "int", nullable=False),
            ColumnSpec("relevance_score", "float", nullable=False),
            ColumnSpec("country_code", "str"),
            ColumnSpec("country_name", "str"),
            ColumnSpec("region", "str"),
            ColumnSpec("city", "str"),
            ColumnSpec("latitude", "float"),
            ColumnSpec("longitude", "float"),
            ColumnSpec("place_kind", "str"),
            ColumnSpec("url", "str"),
            ColumnSpec("publisher", "str"),
            ColumnSpec("published_at", "datetime"),
            ColumnSpec("source_updated_at", "datetime"),
            ColumnSpec("media_leaning", "str"),
            ColumnSpec("media_reliability", "float"),
            ColumnSpec("media_hidden", "bool", nullable=False),
            ColumnSpec("is_fictional", "bool", nullable=False),
            ColumnSpec("is_journalist", "bool", nullable=False),
            ColumnSpec("is_parent_event", "bool", nullable=False),
            ColumnSpec("parent_event_id", "uuid"),
            ColumnSpec("event_size", "str"),
            ColumnSpec("event_scope", "str"),
            ColumnSpec("subevent_count", "int", nullable=False),
            ColumnSpec("i18n_json", "str"),
        ),
    ),
    SnapshotTableSpec(
        name="media_outlet",
        primary_keys=("domain",),
        keyset_col="domain",
        columns=(
            ColumnSpec("domain", "str", nullable=False),
            ColumnSpec("name", "str", nullable=False),
            ColumnSpec("aliases_csv", "str"),
            ColumnSpec("country_code", "str"),
            ColumnSpec("political_leaning", "str", nullable=False),
            ColumnSpec("leaning_score", "float", nullable=False),
            ColumnSpec("reliability_tier", "str", nullable=False),
            ColumnSpec("reliability_score", "float", nullable=False),
            ColumnSpec("is_state_media", "bool", nullable=False),
            ColumnSpec("is_visible", "bool", nullable=False),
            ColumnSpec("is_filtered_out", "bool", nullable=False),
            ColumnSpec("publication_count", "int", nullable=False),
            ColumnSpec("human_verified", "bool", nullable=False),
            ColumnSpec("notes", "str"),
            ColumnSpec("updated_at", "datetime", nullable=False),
        ),
    ),
    SnapshotTableSpec(
        name="entity_alias",
        primary_keys=("alias_id",),
        keyset_col="alias_id",
        columns=(
            ColumnSpec("alias_id", "uuid", nullable=False),
            ColumnSpec("canonical_id", "uuid", nullable=False),
            ColumnSpec("entity_type", "str", nullable=False),
            ColumnSpec("reason", "str", nullable=False),
            ColumnSpec("merged_at", "datetime", nullable=False),
        ),
    ),
    SnapshotTableSpec(
        name="connection",
        primary_keys=("id",),
        keyset_col="id",
        columns=(
            ColumnSpec("id", "uuid", nullable=False),
            ColumnSpec("source_id", "uuid", nullable=False),
            ColumnSpec("target_id", "uuid", nullable=False),
            ColumnSpec("source_type", "str"),
            ColumnSpec("target_type", "str"),
            ColumnSpec("effective_at", "datetime"),
            ColumnSpec("label", "str", nullable=False),
            ColumnSpec("description", "str"),
            ColumnSpec("start_time", "datetime"),
            ColumnSpec("end_time", "datetime"),
            ColumnSpec("origin", "str", nullable=False),
            ColumnSpec("freshness", "float", nullable=False),
            ColumnSpec("weight", "float", nullable=False),
            ColumnSpec("smart_rank_score", "float", nullable=False),
            ColumnSpec("weight_updated_at", "datetime"),
        ),
    ),
    SnapshotTableSpec(
        name="source_reference",
        primary_keys=("id",),
        keyset_col="id",
        columns=(
            ColumnSpec("id", "uuid", nullable=False),
            ColumnSpec("target_type", "str", nullable=False),
            ColumnSpec("target_id", "uuid", nullable=False),
            ColumnSpec("source_name", "str", nullable=False),
            ColumnSpec("external_id", "str", nullable=False),
            ColumnSpec("url", "str", nullable=False),
            ColumnSpec("title", "str"),
            ColumnSpec("revision_id", "str"),
            ColumnSpec("published_at", "datetime"),
            ColumnSpec("source_updated_at", "datetime"),
            ColumnSpec("fetched_at", "datetime", nullable=False),
        ),
    ),
    SnapshotTableSpec(
        name="entity_vector",
        primary_keys=("entity_id",),
        keyset_col="entity_id",
        columns=(
            ColumnSpec("entity_id", "uuid", nullable=False),
            ColumnSpec("vector_dim", "int", nullable=False),
            ColumnSpec("vector_json", "str", nullable=False),
            ColumnSpec("norm", "float", nullable=False),
            ColumnSpec("feature_count", "int", nullable=False),
            ColumnSpec("vector_version", "str", nullable=False),
            ColumnSpec("updated_at", "datetime", nullable=False),
        ),
    ),
    SnapshotTableSpec(
        name="entity_similarity",
        primary_keys=("source_id", "target_id"),
        columns=(
            ColumnSpec("source_id", "uuid", nullable=False),
            ColumnSpec("target_id", "uuid", nullable=False),
            ColumnSpec("score", "float", nullable=False),
            ColumnSpec("graph_score", "float", nullable=False),
            ColumnSpec("text_score", "float", nullable=False),
            ColumnSpec("geo_score", "float", nullable=False),
            ColumnSpec("shared_events", "int", nullable=False),
            ColumnSpec("shared_orgs", "int", nullable=False),
            ColumnSpec("shared_places", "int", nullable=False),
            ColumnSpec("reasons_json", "str"),
            ColumnSpec("updated_at", "datetime", nullable=False),
        ),
    ),
    SnapshotTableSpec(
        name="event_mention_projection",
        primary_keys=("event_id", "group_rank"),
        columns=(
            ColumnSpec("event_id", "uuid", nullable=False),
            ColumnSpec("group_rank", "int", nullable=False),
            ColumnSpec("canonical_connection_id", "uuid", nullable=False),
            ColumnSpec("canonical_publication_id", "uuid", nullable=False),
            ColumnSpec("article_copies_count", "int", nullable=False),
            ColumnSpec("payload_json", "str", nullable=False),
            ColumnSpec("updated_at", "datetime", nullable=False),
        ),
    ),
    SnapshotTableSpec(
        name="person_feed_projection",
        primary_keys=("person_id",),
        keyset_col="person_id",
        columns=(
            ColumnSpec("person_id", "uuid", nullable=False),
            ColumnSpec("top_events_json", "str", nullable=False),
            ColumnSpec("connection_breakdown_json", "str", nullable=False),
            ColumnSpec("event_count", "int", nullable=False),
            ColumnSpec("updated_at", "datetime", nullable=False),
        ),
    ),
    SnapshotTableSpec(
        name="person_feed_scope_meta",
        primary_keys=("scope_key",),
        columns=(
            ColumnSpec("scope_key", "str", nullable=False),
            ColumnSpec("total_count", "int", nullable=False),
            ColumnSpec("materialized_count", "int", nullable=False),
            ColumnSpec("updated_at", "datetime", nullable=False),
        ),
    ),
    SnapshotTableSpec(
        name="person_feed_scope_rank",
        primary_keys=("scope_key", "rank_order"),
        columns=(
            ColumnSpec("scope_key", "str", nullable=False),
            ColumnSpec("rank_order", "int", nullable=False),
            ColumnSpec("person_id", "uuid", nullable=False),
            ColumnSpec("payload_json", "str", nullable=False),
            ColumnSpec("updated_at", "datetime", nullable=False),
        ),
    ),
    SnapshotTableSpec(
        name="geo_scope",
        primary_keys=("scope_key",),
        columns=(
            ColumnSpec("scope_key", "str", nullable=False),
            ColumnSpec("label", "str", nullable=False),
            ColumnSpec("country_codes_csv", "str", nullable=False),
            ColumnSpec("human_verified", "bool", nullable=False),
            ColumnSpec("updated_at", "datetime", nullable=False),
        ),
    ),
    SnapshotTableSpec(
        name="weight_policy",
        primary_keys=("policy_key",),
        columns=(
            ColumnSpec("policy_key", "str", nullable=False),
            ColumnSpec("source_type", "str", nullable=False),
            ColumnSpec("label", "str", nullable=False),
            ColumnSpec("target_type", "str", nullable=False),
            ColumnSpec("base_weight", "float", nullable=False),
            ColumnSpec("decay_scale_hours", "float", nullable=False),
            ColumnSpec("secondary_scale_hours", "float"),
            ColumnSpec("fast_weight", "float", nullable=False),
            ColumnSpec("decay_shift", "float", nullable=False),
            ColumnSpec("min_freshness", "float", nullable=False),
            ColumnSpec("unknown_freshness", "float", nullable=False),
            ColumnSpec("ongoing_freshness", "float"),
            ColumnSpec("human_verified", "bool", nullable=False),
            ColumnSpec("updated_at", "datetime", nullable=False),
        ),
    ),
    SnapshotTableSpec(
        name="editorial_feedback",
        primary_keys=("id",),
        keyset_col="id",
        columns=(
            ColumnSpec("id", "uuid", nullable=False),
            ColumnSpec("category", "str", nullable=False),
            ColumnSpec("target_name", "str"),
            ColumnSpec("target_entity_id", "uuid"),
            ColumnSpec("message", "str", nullable=False),
            ColumnSpec("status", "str", nullable=False),
            ColumnSpec("author_id", "int"),
            ColumnSpec("author_email", "str", nullable=False),
            ColumnSpec("author_role", "str", nullable=False),
            ColumnSpec("created_at", "datetime", nullable=False),
            ColumnSpec("resolved_at", "datetime"),
            ColumnSpec("resolved_by_email", "str"),
        ),
    ),
    SnapshotTableSpec(
        name="person_duplicate_candidate",
        primary_keys=("id",),
        keyset_col="id",
        columns=(
            ColumnSpec("id", "uuid", nullable=False),
            ColumnSpec("person_a_id", "uuid", nullable=False),
            ColumnSpec("person_b_id", "uuid", nullable=False),
            ColumnSpec("similarity_score", "float", nullable=False),
            ColumnSpec("description_similarity", "float", nullable=False),
            ColumnSpec("name_similarity", "float", nullable=False),
            ColumnSpec("shared_neighbors", "int", nullable=False),
            ColumnSpec("match_reasons_json", "str"),
            ColumnSpec("status", "str", nullable=False),
            ColumnSpec("merged_into_id", "uuid"),
            ColumnSpec("reviewed_by_email", "str"),
            ColumnSpec("reviewed_at", "datetime"),
            ColumnSpec("created_at", "datetime", nullable=False),
        ),
    ),
    SnapshotTableSpec(
        name="pipeline_run",
        primary_keys=("id",),
        keyset_col="id",
        columns=(
            ColumnSpec("id", "uuid", nullable=False),
            ColumnSpec("pipeline_name", "str", nullable=False),
            ColumnSpec("status", "str", nullable=False),
            ColumnSpec("started_at", "datetime", nullable=False),
            ColumnSpec("finished_at", "datetime"),
            ColumnSpec("duration_ms", "float"),
            ColumnSpec("summary_json", "str"),
            ColumnSpec("error_message", "str"),
            ColumnSpec("error_traceback", "str"),
        ),
    ),
    SnapshotTableSpec(
        name="dirty_work_queue",
        primary_keys=("id",),
        keyset_col="id",
        columns=(
            ColumnSpec("id", "uuid", nullable=False),
            ColumnSpec("entity_id", "uuid"),
            ColumnSpec("entity_type", "str"),
            ColumnSpec("reason", "str", nullable=False),
            ColumnSpec("created_at", "datetime", nullable=False),
            ColumnSpec("processed_at", "datetime"),
        ),
    ),
    SnapshotTableSpec(
        name="user",
        primary_keys=("id",),
        keyset_col="id",
        sensitive=True,
        columns=(
            ColumnSpec("id", "int", nullable=False),
            ColumnSpec("name", "str", nullable=False),
            ColumnSpec("email", "str", nullable=False),
            ColumnSpec("password_hash", "str", nullable=False),
            ColumnSpec("role", "str", nullable=False),
            ColumnSpec("is_active", "bool", nullable=False),
            ColumnSpec("token_version", "int", nullable=False),
            ColumnSpec("failed_login_attempts", "int", nullable=False),
            ColumnSpec("locked_until", "datetime"),
            ColumnSpec("created_at", "datetime", nullable=False),
            ColumnSpec("last_login_at", "datetime"),
        ),
    ),
)

SNAPSHOT_TABLE_BY_NAME: dict[str, SnapshotTableSpec] = {
    spec.name: spec for spec in SNAPSHOT_TABLE_SPECS
}


@dataclass(frozen=True)
class TableArtifactMeta:
    """Checksummed metadata for a single exported table artifact on disk."""

    table: str
    filename: str
    format: str
    row_count: int
    byte_size: int
    sha256: str
    columns: list[str]


@dataclass(frozen=True)
class SnapshotManifest:
    """Immutable manifest describing a single versioned database snapshot on disk."""

    version: str
    schema_version: str
    format: str
    created_at: str
    source_pipeline: str
    parent_version: str | None
    alembic_revision: str | None
    include_users: bool
    total_rows: int
    total_bytes: int
    tables: dict[str, TableArtifactMeta]
    notes: str | None = None

    def to_dict(self) -> dict[str, Any]:
        return {
            "version": self.version,
            "schema_version": self.schema_version,
            "format": self.format,
            "created_at": self.created_at,
            "source_pipeline": self.source_pipeline,
            "parent_version": self.parent_version,
            "alembic_revision": self.alembic_revision,
            "include_users": self.include_users,
            "total_rows": self.total_rows,
            "total_bytes": self.total_bytes,
            "notes": self.notes,
            "tables": {k: asdict(v) for k, v in self.tables.items()},
        }

    @classmethod
    def from_dict(cls, raw: dict[str, Any]) -> SnapshotManifest:
        raw_tables = raw.get("tables") or {}
        parsed_tables = {
            k: TableArtifactMeta(
                table=str(v["table"]),
                filename=str(v["filename"]),
                format=str(v.get("format", raw.get("format", "parquet"))),
                row_count=int(v["row_count"]),
                byte_size=int(v["byte_size"]),
                sha256=str(v["sha256"]),
                columns=[str(c) for c in (v.get("columns") or [])],
            )
            for k, v in raw_tables.items()
        }
        return cls(
            version=str(raw["version"]),
            schema_version=str(raw.get("schema_version", SNAPSHOT_SCHEMA_VERSION)),
            format=str(raw.get("format", "parquet")),
            created_at=str(raw["created_at"]),
            source_pipeline=str(raw.get("source_pipeline", "unknown")),
            parent_version=raw.get("parent_version"),
            alembic_revision=raw.get("alembic_revision"),
            include_users=bool(raw.get("include_users", False)),
            total_rows=int(raw.get("total_rows", 0)),
            total_bytes=int(raw.get("total_bytes", 0)),
            notes=raw.get("notes"),
            tables=parsed_tables,
        )


@dataclass(frozen=True)
class SnapshotVerification:
    """Result of validating checksums and readability of a disk snapshot."""

    version: str
    valid: bool
    checked_tables: int
    total_rows: int
    errors: list[str] = field(default_factory=list)


@dataclass(frozen=True)
class RestoreStats:
    """Summary metrics produced by restoring a disk snapshot into a database."""

    version: str
    format: str
    tables_restored: dict[str, int]
    total_rows_restored: int
    duration_ms: float


# ── Helpers ───────────────────────────────────────────────────────────────────


def default_snapshot_version(prefix: str = "v") -> str:
    """Generate a monotonic UTC snapshot version tag (e.g. `v20261229T134512Z`)."""
    now = datetime.now(UTC)
    return f"{prefix}{now.strftime('%Y%m%dT%H%M%SZ')}"


def _safe_version_name(version: str) -> str:
    clean = version.strip()
    if not clean or "/" in clean or "\\" in clean or clean in {".", ".."}:
        raise ValueError(f"Invalid snapshot version name: {version!r}")
    return clean


def _normalize_asyncpg_dsn(database_url: str) -> str:
    for prefix in ("cockroachdb+asyncpg://", "postgresql+asyncpg://"):
        if database_url.startswith(prefix):
            return "postgresql://" + database_url[len(prefix) :]
    if database_url.startswith("cockroachdb://"):
        return "postgresql://" + database_url[len("cockroachdb://") :]
    return database_url


def _extract_sqlite_path(database_url: str) -> str:
    for prefix in ("sqlite+aiosqlite:///", "sqlite:///"):
        if database_url.startswith(prefix):
            return database_url[len(prefix) :]
    raise ValueError(f"Unsupported SQLite URL: {database_url}")


def _sha256_file(path: Path) -> str:
    h = hashlib.sha256()
    with path.open("rb") as fh:
        while chunk := fh.read(1024 * 1024):
            h.update(chunk)
    return h.hexdigest()


def _quote_ident(name: str) -> str:
    if not name.replace("_", "").isalnum():
        raise ValueError(f"Invalid SQL identifier: {name!r}")
    return f'"{name}"'


def _coerce_value_for_polars(val: Any, kind: str) -> Any:
    if val is None:
        return None
    if kind == "uuid":
        return str(uuid.UUID(str(val)))
    if kind == "str":
        return str(val)
    if kind == "int":
        return int(val)
    if kind == "float":
        return float(val)
    if kind == "bool":
        return bool(val)
    if kind == "datetime":
        if isinstance(val, datetime):
            return val.replace(tzinfo=None)
        if isinstance(val, str):
            raw = val.strip().replace("Z", "+00:00")
            if not raw:
                return None
            return datetime.fromisoformat(raw).replace(tzinfo=None)
    return val


def _coerce_value_for_pg(val: Any, kind: str) -> Any:
    if val is None:
        return None
    if kind == "uuid":
        return val if isinstance(val, uuid.UUID) else uuid.UUID(str(val))
    if kind == "str":
        return str(val)
    if kind == "int":
        return int(val)
    if kind == "float":
        return float(val)
    if kind == "bool":
        return bool(val)
    if kind == "datetime":
        if isinstance(val, datetime):
            return val.replace(tzinfo=None)
        if isinstance(val, str):
            return datetime.fromisoformat(val).replace(tzinfo=None)
    return val


def _coerce_value_for_sqlite(val: Any, kind: str) -> Any:
    if val is None:
        return None
    if kind == "uuid":
        return uuid.UUID(str(val)).hex
    if kind == "bool":
        return 1 if bool(val) else 0
    if kind == "datetime":
        if isinstance(val, datetime):
            return val.replace(tzinfo=None).isoformat(sep=" ")
        if isinstance(val, str):
            return datetime.fromisoformat(val).replace(tzinfo=None).isoformat(sep=" ")
    return val


async def _exec_pg_retry(
    conn: asyncpg.Connection,
    sql: str,
    *args: Any,
    max_attempts: int = 5,
    base_delay: float = 0.15,
) -> str:
    for attempt in range(1, max_attempts + 1):
        try:
            return str(await conn.execute(sql, *args))
        except (
            asyncpg.SerializationError,
            asyncpg.DeadlockDetectedError,
            asyncpg.PostgresError,
        ) as exc:
            sqlstate = getattr(exc, "sqlstate", None)
            if sqlstate not in {"40001", "40P01"} or attempt >= max_attempts:
                raise
            delay = min(3.0, base_delay * (2 ** (attempt - 1)))
            await asyncio.sleep(delay + random.uniform(0.0, delay * 0.35))
    raise RuntimeError("Exhausted DB retry attempts")  # pragma: no cover


def _select_table_specs(
    *,
    include_users: bool = False,
    tables: Sequence[str] | None = None,
) -> list[SnapshotTableSpec]:
    if tables is not None:
        wanted = {t.strip() for t in tables if t.strip()}
        unknown = wanted - set(SNAPSHOT_TABLE_BY_NAME.keys())
        if unknown:
            raise ValueError(f"Unknown snapshot table(s): {sorted(unknown)}")
        return [s for s in SNAPSHOT_TABLE_SPECS if s.name in wanted]
    return [s for s in SNAPSHOT_TABLE_SPECS if include_users or not s.sensitive]


def _normalize_frame_to_spec(df: pl.DataFrame, spec: SnapshotTableSpec) -> pl.DataFrame:
    """Align a Polars DataFrame cleanly to the exact column order & dtypes of `spec`."""
    schema = spec.polars_schema()
    if df.height == 0 and df.width == 0:
        return pl.DataFrame(schema=schema)
    exprs: list[pl.Expr] = []
    for col_spec in spec.columns:
        if col_spec.name in df.columns:
            exprs.append(pl.col(col_spec.name).cast(col_spec.polars_dtype))
        else:
            default_val: Any = None
            if not col_spec.nullable:
                default_val = {
                    "bool": False,
                    "int": 0,
                    "float": 0.0,
                    "str": "",
                }.get(col_spec.kind)
            exprs.append(
                pl.lit(default_val).cast(col_spec.polars_dtype).alias(col_spec.name)
            )
    return df.select(exprs)


def _write_table_artifact(
    df: pl.DataFrame,
    spec: SnapshotTableSpec,
    version_dir: Path,
    *,
    fmt: DiskFormat,
) -> TableArtifactMeta:
    """Atomically write a single table to Parquet (Zstd) or JSONL.gz + compute SHA-256."""
    if fmt not in SUPPORTED_DISK_FORMATS:
        raise ValueError(
            f"Unsupported disk format {fmt!r}. Choose from {SUPPORTED_DISK_FORMATS}."
        )
    norm_df = _normalize_frame_to_spec(df, spec)
    version_dir.mkdir(parents=True, exist_ok=True)

    if fmt == "parquet":
        filename = f"{spec.name}.parquet"
        final_path = version_dir / filename
        tmp_path = version_dir / f".{filename}.tmp"
        norm_df.write_parquet(tmp_path, compression="zstd")
        os.replace(tmp_path, final_path)
    else:
        filename = f"{spec.name}.jsonl.gz"
        final_path = version_dir / filename
        tmp_path = version_dir / f".{filename}.tmp"
        with gzip.open(tmp_path, "wt", encoding="utf-8") as fh:
            for row in norm_df.iter_rows(named=True):
                encoded: dict[str, Any] = {}
                for col_spec in spec.columns:
                    v = row[col_spec.name]
                    if isinstance(v, datetime):
                        encoded[col_spec.name] = v.replace(tzinfo=None).isoformat()
                    else:
                        encoded[col_spec.name] = v
                fh.write(json.dumps(encoded, ensure_ascii=False) + "\n")
        os.replace(tmp_path, final_path)

    return TableArtifactMeta(
        table=spec.name,
        filename=filename,
        format=fmt,
        row_count=norm_df.height,
        byte_size=final_path.stat().st_size,
        sha256=_sha256_file(final_path),
        columns=list(norm_df.columns),
    )


def _read_table_artifact(
    version_dir: Path, meta: TableArtifactMeta, spec: SnapshotTableSpec
) -> pl.DataFrame:
    """Read a single table artifact (Parquet or JSONL.gz) into a schema-typed DataFrame."""
    path = version_dir / meta.filename
    if not path.exists():
        raise FileNotFoundError(f"Snapshot artifact missing: {path}")

    if meta.format == "parquet" or meta.filename.endswith(".parquet"):
        df = pl.read_parquet(str(path))
        return _normalize_frame_to_spec(df, spec)

    rows_by_col: dict[str, list[Any]] = {c.name: [] for c in spec.columns}
    with gzip.open(path, "rt", encoding="utf-8") as fh:
        for line in fh:
            if not line.strip():
                continue
            obj = json.loads(line)
            for c in spec.columns:
                rows_by_col[c.name].append(
                    _coerce_value_for_polars(obj.get(c.name), c.kind)
                )
    if not any(rows_by_col.values()):
        return pl.DataFrame(schema=spec.polars_schema())
    return pl.DataFrame(rows_by_col, schema=spec.polars_schema())


# ── Snapshot Catalog Management ───────────────────────────────────────────────


def resolve_snapshot_version(snapshots_dir: Path, version: str = "latest") -> str:
    """Resolve `'latest'` via `<snapshots_dir>/LATEST` or validate an explicit version."""
    if version.strip().lower() == "latest":
        latest_file = snapshots_dir / "LATEST"
        if latest_file.exists():
            val = latest_file.read_text(encoding="utf-8").strip()
            if val:
                return _safe_version_name(val)
        entries = list_snapshots(snapshots_dir)
        if not entries:
            raise FileNotFoundError(
                f"No snapshots found under {snapshots_dir}. Run `caatch-pipelines snapshot export` first."
            )
        return str(entries[-1]["version"])
    return _safe_version_name(version)


def read_snapshot_manifest(
    snapshots_dir: Path, version: str = "latest"
) -> SnapshotManifest:
    resolved = resolve_snapshot_version(snapshots_dir, version)
    manifest_path = snapshots_dir / resolved / "manifest.json"
    if not manifest_path.exists():
        raise FileNotFoundError(f"Snapshot manifest not found: {manifest_path}")
    return SnapshotManifest.from_dict(
        json.loads(manifest_path.read_text(encoding="utf-8"))
    )


def list_snapshots(snapshots_dir: Path) -> list[dict[str, Any]]:
    """Return ordered version metadata entries for all snapshots stored on disk."""
    if not snapshots_dir.exists():
        return []
    index_path = snapshots_dir / "index.json"
    if index_path.exists():
        try:
            data = json.loads(index_path.read_text(encoding="utf-8"))
            if isinstance(data, list):
                # Keep only entries whose directory still exists on disk
                existing = [
                    item
                    for item in data
                    if isinstance(item, dict)
                    and (
                        snapshots_dir / str(item.get("version", "")) / "manifest.json"
                    ).exists()
                ]
                return existing
        except (json.JSONDecodeError, OSError):
            pass

    # Rebuild cleanly from manifest.json files if index.json is absent/stale
    found: list[dict[str, Any]] = []
    for child in sorted(snapshots_dir.iterdir()):
        mp = child / "manifest.json"
        if child.is_dir() and mp.exists():
            m = SnapshotManifest.from_dict(json.loads(mp.read_text(encoding="utf-8")))
            found.append(
                {
                    "version": m.version,
                    "created_at": m.created_at,
                    "format": m.format,
                    "source_pipeline": m.source_pipeline,
                    "parent_version": m.parent_version,
                    "alembic_revision": m.alembic_revision,
                    "total_rows": m.total_rows,
                    "total_bytes": m.total_bytes,
                    "table_counts": {t: tm.row_count for t, tm in m.tables.items()},
                }
            )
    found.sort(key=lambda item: str(item.get("created_at", "")))
    return found


def _update_snapshot_index(snapshots_dir: Path, manifest: SnapshotManifest) -> None:
    snapshots_dir.mkdir(parents=True, exist_ok=True)
    entries = [
        item
        for item in list_snapshots(snapshots_dir)
        if item.get("version") != manifest.version
    ]
    entries.append(
        {
            "version": manifest.version,
            "created_at": manifest.created_at,
            "format": manifest.format,
            "source_pipeline": manifest.source_pipeline,
            "parent_version": manifest.parent_version,
            "alembic_revision": manifest.alembic_revision,
            "total_rows": manifest.total_rows,
            "total_bytes": manifest.total_bytes,
            "table_counts": {t: tm.row_count for t, tm in manifest.tables.items()},
        }
    )
    index_path = snapshots_dir / "index.json"
    tmp_idx = snapshots_dir / ".index.json.tmp"
    tmp_idx.write_text(
        json.dumps(entries, indent=2, ensure_ascii=False), encoding="utf-8"
    )
    os.replace(tmp_idx, index_path)

    latest_path = snapshots_dir / "LATEST"
    tmp_latest = snapshots_dir / ".LATEST.tmp"
    tmp_latest.write_text(f"{manifest.version}\n", encoding="utf-8")
    os.replace(tmp_latest, latest_path)


def verify_snapshot(
    snapshots_dir: Path, version: str = "latest"
) -> SnapshotVerification:
    """Validate SHA-256 checksums and readable row counts for every table in a snapshot."""
    resolved = resolve_snapshot_version(snapshots_dir, version)
    manifest = read_snapshot_manifest(snapshots_dir, resolved)
    vdir = snapshots_dir / resolved
    errors: list[str] = []
    total_rows = 0
    for table_name, meta in manifest.tables.items():
        path = vdir / meta.filename
        if not path.exists():
            errors.append(f"Missing artifact file for {table_name}: {meta.filename}")
            continue
        actual_hash = _sha256_file(path)
        if actual_hash != meta.sha256:
            errors.append(
                f"SHA-256 mismatch for {table_name}: expected {meta.sha256[:12]}..., got {actual_hash[:12]}..."
            )
            continue
        spec = SNAPSHOT_TABLE_BY_NAME.get(table_name)
        if spec is not None:
            try:
                df = _read_table_artifact(vdir, meta, spec)
                if df.height != meta.row_count:
                    errors.append(
                        f"Row count mismatch for {table_name}: manifest={meta.row_count}, file={df.height}"
                    )
                total_rows += df.height
            except Exception as exc:  # noqa: BLE001
                errors.append(f"Unreadable artifact for {table_name}: {exc}")
    return SnapshotVerification(
        version=resolved,
        valid=len(errors) == 0,
        checked_tables=len(manifest.tables),
        total_rows=total_rows,
        errors=errors,
    )


def diff_snapshots(
    snapshots_dir: Path, version_a: str, version_b: str
) -> dict[str, Any]:
    """Compare per-table row counts, checksums, and sizes between two disk versions."""
    ma = read_snapshot_manifest(snapshots_dir, version_a)
    mb = read_snapshot_manifest(snapshots_dir, version_b)
    all_tables = sorted(set(ma.tables.keys()) | set(mb.tables.keys()))
    deltas: dict[str, dict[str, Any]] = {}
    for tbl in all_tables:
        ta = ma.tables.get(tbl)
        tb = mb.tables.get(tbl)
        rows_a = ta.row_count if ta else 0
        rows_b = tb.row_count if tb else 0
        deltas[tbl] = {
            "rows_a": rows_a,
            "rows_b": rows_b,
            "row_delta": rows_b - rows_a,
            "changed": (ta.sha256 if ta else None) != (tb.sha256 if tb else None),
        }
    return {
        "version_a": ma.version,
        "version_b": mb.version,
        "total_rows_a": ma.total_rows,
        "total_rows_b": mb.total_rows,
        "total_row_delta": mb.total_rows - ma.total_rows,
        "tables": deltas,
    }


def prune_snapshots(snapshots_dir: Path, *, keep_latest: int = 10) -> int:
    """Delete older versioned snapshot directories while keeping the newest `keep_latest`."""
    if keep_latest < 1:
        raise ValueError("keep_latest must be >= 1")
    entries = list_snapshots(snapshots_dir)
    if len(entries) <= keep_latest:
        return 0
    to_remove = entries[:-keep_latest]
    removed = 0
    for item in to_remove:
        v = str(item.get("version", ""))
        if not v:
            continue
        target = snapshots_dir / v
        if target.exists() and target.is_dir():
            shutil.rmtree(target, ignore_errors=True)
            removed += 1
    remaining = list_snapshots(snapshots_dir)
    index_path = snapshots_dir / "index.json"
    tmp_idx = snapshots_dir / ".index.json.tmp"
    tmp_idx.write_text(
        json.dumps(remaining, indent=2, ensure_ascii=False), encoding="utf-8"
    )
    os.replace(tmp_idx, index_path)
    if remaining:
        latest_path = snapshots_dir / "LATEST"
        latest_path.write_text(f"{remaining[-1]['version']}\n", encoding="utf-8")
    return removed


# ── Pure-Disk Polars Read/Write API (used by offline dual-target pipelines) ──


def read_snapshot_tables(
    snapshots_dir: Path,
    *,
    version: str = "latest",
    tables: Sequence[str] | None = None,
    verify_checksums: bool = False,
) -> tuple[SnapshotManifest, dict[str, pl.DataFrame]]:
    """Load a versioned snapshot (Parquet or JSONL.gz) into typed Polars DataFrames."""
    resolved = resolve_snapshot_version(snapshots_dir, version)
    if verify_checksums:
        check = verify_snapshot(snapshots_dir, resolved)
        if not check.valid:
            raise ValueError(
                f"Snapshot {resolved} failed verification: {'; '.join(check.errors)}"
            )
    manifest = read_snapshot_manifest(snapshots_dir, resolved)
    vdir = snapshots_dir / resolved
    wanted = set(tables) if tables is not None else set(manifest.tables.keys())
    loaded: dict[str, pl.DataFrame] = {}
    for spec in SNAPSHOT_TABLE_SPECS:
        if spec.name not in wanted:
            continue
        meta = manifest.tables.get(spec.name)
        if meta is None:
            loaded[spec.name] = pl.DataFrame(schema=spec.polars_schema())
        else:
            loaded[spec.name] = _read_table_artifact(vdir, meta, spec)
    return manifest, loaded


def write_snapshot_tables(
    snapshots_dir: Path,
    table_frames: dict[str, pl.DataFrame],
    *,
    version: str | None = None,
    fmt: DiskFormat = "parquet",
    source_pipeline: str = "offline_pipeline",
    parent_version: str | None = None,
    alembic_revision: str | None = None,
    include_users: bool = False,
    notes: str | None = None,
) -> SnapshotManifest:
    """Persist in-memory Polars DataFrames as a new immutable versioned disk snapshot."""
    if fmt not in SUPPORTED_DISK_FORMATS:
        raise ValueError(
            f"Unsupported disk format {fmt!r}. Choose from {SUPPORTED_DISK_FORMATS}."
        )
    ver = _safe_version_name(version or default_snapshot_version())
    vdir = snapshots_dir / ver
    # Avoid accidental partial overwrite by staging in a sibling temp directory
    staging = snapshots_dir / f".staging_{ver}_{uuid.uuid4().hex[:8]}"
    staging.mkdir(parents=True, exist_ok=True)
    try:
        artifacts: dict[str, TableArtifactMeta] = {}
        total_rows = 0
        total_bytes = 0
        for spec in _select_table_specs(include_users=include_users):
            df = table_frames.get(spec.name)
            if df is None:
                df = pl.DataFrame(schema=spec.polars_schema())
            meta = _write_table_artifact(df, spec, staging, fmt=fmt)
            artifacts[spec.name] = meta
            total_rows += meta.row_count
            total_bytes += meta.byte_size

        manifest = SnapshotManifest(
            version=ver,
            schema_version=SNAPSHOT_SCHEMA_VERSION,
            format=fmt,
            created_at=datetime.now(UTC).isoformat(),
            source_pipeline=source_pipeline,
            parent_version=parent_version,
            alembic_revision=alembic_revision,
            include_users=include_users,
            total_rows=total_rows,
            total_bytes=total_bytes,
            notes=notes,
            tables=artifacts,
        )
        (staging / "manifest.json").write_text(
            json.dumps(manifest.to_dict(), indent=2, ensure_ascii=False),
            encoding="utf-8",
        )
        if vdir.exists():
            shutil.rmtree(vdir)
        shutil.move(str(staging), str(vdir))
        _update_snapshot_index(snapshots_dir, manifest)
        return manifest
    except Exception:
        shutil.rmtree(staging, ignore_errors=True)
        raise


# ── Database -> Versioned Disk Snapshot Export ────────────────────────────────


async def _export_table_pg(
    conn: asyncpg.Connection,
    spec: SnapshotTableSpec,
    *,
    batch_size: int = 40000,
) -> pl.DataFrame:
    existing_cols = {
        str(r["column_name"])
        for r in await conn.fetch(
            """
            SELECT column_name
            FROM information_schema.columns
            WHERE table_schema = 'public' AND table_name = $1
            """,
            spec.name,
        )
    }
    if not existing_cols:
        return pl.DataFrame(schema=spec.polars_schema())

    active_cols = [c for c in spec.columns if c.name in existing_cols]
    select_list = ", ".join(_quote_ident(c.name) for c in active_cols)
    tbl_quoted = _quote_ident(spec.name)

    cols_data: dict[str, list[Any]] = {c.name: [] for c in spec.columns}
    if spec.keyset_col and spec.keyset_col in existing_cols:
        key_col = _quote_ident(spec.keyset_col)
        last_key: Any = None
        while True:
            if last_key is None:
                rows = await conn.fetch(
                    f"SELECT {select_list} FROM {tbl_quoted} ORDER BY {key_col} ASC LIMIT $1",
                    batch_size,
                )
            else:
                rows = await conn.fetch(
                    f"SELECT {select_list} FROM {tbl_quoted} WHERE {key_col} > $1 ORDER BY {key_col} ASC LIMIT $2",
                    last_key,
                    batch_size,
                )
            if not rows:
                break
            for r in rows:
                for c in spec.columns:
                    val = r[c.name] if c.name in existing_cols else None
                    cols_data[c.name].append(_coerce_value_for_polars(val, c.kind))
            last_key = rows[-1][spec.keyset_col]
            if len(rows) < batch_size:
                break
    else:
        pk_order = ", ".join(
            f"{_quote_ident(pk)} ASC" for pk in spec.primary_keys if pk in existing_cols
        )
        order_clause = f" ORDER BY {pk_order}" if pk_order else ""
        offset = 0
        while True:
            rows = await conn.fetch(
                f"SELECT {select_list} FROM {tbl_quoted}{order_clause} LIMIT $1 OFFSET $2",
                batch_size,
                offset,
            )
            if not rows:
                break
            for r in rows:
                for c in spec.columns:
                    val = r[c.name] if c.name in existing_cols else None
                    cols_data[c.name].append(_coerce_value_for_polars(val, c.kind))
            if len(rows) < batch_size:
                break
            offset += batch_size

    if not any(cols_data.values()):
        return pl.DataFrame(schema=spec.polars_schema())
    return pl.DataFrame(cols_data, schema=spec.polars_schema())


def _export_db_sqlite(
    database_url: str,
    snapshots_dir: Path,
    *,
    version: str,
    fmt: DiskFormat,
    source_pipeline: str,
    parent_version: str | None,
    include_users: bool,
    tables: Sequence[str] | None,
    notes: str | None,
) -> SnapshotManifest:
    db_path = _extract_sqlite_path(database_url)
    conn = sqlite3.connect(db_path)
    try:
        cur = conn.cursor()
        existing_tables = {
            str(r[0])
            for r in cur.execute(
                "SELECT name FROM sqlite_master WHERE type='table'"
            ).fetchall()
        }
        alembic_rev: str | None = None
        if "alembic_version" in existing_tables:
            row = cur.execute(
                "SELECT version_num FROM alembic_version LIMIT 1"
            ).fetchone()
            if row:
                alembic_rev = str(row[0])

        frames: dict[str, pl.DataFrame] = {}
        for spec in _select_table_specs(include_users=include_users, tables=tables):
            if spec.name not in existing_tables:
                frames[spec.name] = pl.DataFrame(schema=spec.polars_schema())
                continue
            tbl_cols = {
                str(r[1])
                for r in cur.execute(
                    f"PRAGMA table_info({_quote_ident(spec.name)})"
                ).fetchall()
            }
            active_cols = [c for c in spec.columns if c.name in tbl_cols]
            if not active_cols:
                frames[spec.name] = pl.DataFrame(schema=spec.polars_schema())
                continue
            select_sql = ", ".join(_quote_ident(c.name) for c in active_cols)
            rows = cur.execute(
                f"SELECT {select_sql} FROM {_quote_ident(spec.name)}"
            ).fetchall()
            cols_data: dict[str, list[Any]] = {c.name: [] for c in spec.columns}
            col_idx = {c.name: idx for idx, c in enumerate(active_cols)}
            for r in rows:
                for c in spec.columns:
                    raw = r[col_idx[c.name]] if c.name in col_idx else None
                    cols_data[c.name].append(_coerce_value_for_polars(raw, c.kind))
            frames[spec.name] = (
                pl.DataFrame(cols_data, schema=spec.polars_schema())
                if rows
                else pl.DataFrame(schema=spec.polars_schema())
            )
    finally:
        conn.close()

    return write_snapshot_tables(
        snapshots_dir,
        frames,
        version=version,
        fmt=fmt,
        source_pipeline=source_pipeline,
        parent_version=parent_version,
        alembic_revision=alembic_rev,
        include_users=include_users,
        notes=notes,
    )


async def export_db_snapshot(
    database_url: str,
    snapshots_dir: Path,
    *,
    version: str | None = None,
    fmt: DiskFormat = "parquet",
    source_pipeline: str = "snapshot_export",
    parent_version: str | None = None,
    include_users: bool = False,
    tables: Sequence[str] | None = None,
    batch_size: int = 40000,
    notes: str | None = None,
) -> SnapshotManifest:
    """Export the database into an immutable, SHA-256 checksummed versioned disk snapshot."""
    ver = _safe_version_name(version or default_snapshot_version())
    if fmt not in SUPPORTED_DISK_FORMATS:
        raise ValueError(
            f"Unsupported disk format {fmt!r}. Choose from {SUPPORTED_DISK_FORMATS}."
        )

    if database_url.startswith(("sqlite:///", "sqlite+aiosqlite:///")):
        return await asyncio.to_thread(
            _export_db_sqlite,
            database_url,
            snapshots_dir,
            version=ver,
            fmt=fmt,
            source_pipeline=source_pipeline,
            parent_version=parent_version,
            include_users=include_users,
            tables=tables,
            notes=notes,
        )

    dsn = _normalize_asyncpg_dsn(database_url)
    conn = await asyncpg.connect(dsn)
    try:
        alembic_rev: str | None = None
        has_alembic = bool(
            await conn.fetchval(
                "SELECT COUNT(*) = 1 FROM information_schema.tables "
                "WHERE table_schema = 'public' AND table_name = 'alembic_version'"
            )
        )
        if has_alembic:
            rev = await conn.fetchval("SELECT version_num FROM alembic_version LIMIT 1")
            alembic_rev = str(rev) if rev is not None else None

        frames: dict[str, pl.DataFrame] = {}
        for spec in _select_table_specs(include_users=include_users, tables=tables):
            frames[spec.name] = await _export_table_pg(
                conn, spec, batch_size=batch_size
            )
    finally:
        await conn.close()

    return write_snapshot_tables(
        snapshots_dir,
        frames,
        version=ver,
        fmt=fmt,
        source_pipeline=source_pipeline,
        parent_version=parent_version,
        alembic_revision=alembic_rev,
        include_users=include_users,
        notes=notes,
    )


# ── Versioned Disk Snapshot -> Full Database Restore ─────────────────────────


async def _restore_table_pg(
    pool: asyncpg.Pool,
    spec: SnapshotTableSpec,
    df: pl.DataFrame,
    *,
    batch_size: int = 1000,
    concurrency: int = 4,
) -> int:
    if df.height == 0:
        return 0
    async with pool.acquire() as conn:
        existing_cols = {
            str(r["column_name"])
            for r in await conn.fetch(
                """
                SELECT column_name
                FROM information_schema.columns
                WHERE table_schema = 'public' AND table_name = $1
                """,
                spec.name,
            )
        }
        if not existing_cols:
            return 0
        tbl_quoted = _quote_ident(spec.name)
        is_empty = not bool(
            await conn.fetchval(f"SELECT EXISTS (SELECT 1 FROM {tbl_quoted} LIMIT 1)")
        )

    active_cols = [c for c in spec.columns if c.name in existing_cols]
    if not active_cols:
        return 0

    pk_list = ", ".join(_quote_ident(pk) for pk in spec.primary_keys)
    pk_set = set(spec.primary_keys)

    # For self-FK tables (entity.parent_event_id), insert NULL parent_event_id first
    # and apply parent_event_id in a second batched pass so child rows never fail FK order.
    defer_self_fk = bool(spec.self_fk_col and spec.self_fk_col in existing_cols)
    pass1_cols = (
        [c for c in active_cols if c.name != spec.self_fk_col]
        if defer_self_fk
        else active_cols
    )

    col_names_sql = ", ".join(_quote_ident(c.name) for c in pass1_cols)
    select_u_sql = ", ".join(f"u.{_quote_ident(c.name)}" for c in pass1_cols)
    unnest_params_sql = ", ".join(
        f"${idx + 1}::{c.pg_array_type}" for idx, c in enumerate(pass1_cols)
    )
    unnest_alias_sql = ", ".join(_quote_ident(c.name) for c in pass1_cols)
    update_cols = [c for c in pass1_cols if c.name not in pk_set]
    if is_empty:
        # Fast path on empty/cleared tables: skip ON CONFLICT DO UPDATE read-before-write overhead
        conflict_clause = ""
    elif update_cols:
        conflict_clause = f"ON CONFLICT ({pk_list}) DO UPDATE SET " + ", ".join(
            f"{_quote_ident(c.name)} = EXCLUDED.{_quote_ident(c.name)}"
            for c in update_cols
        )
    else:
        conflict_clause = f"ON CONFLICT ({pk_list}) DO NOTHING"

    # Guard FK integrity cleanly on restore for tables referencing entity(id)
    fk_filter_sql = ""
    if spec.name == "connection":
        fk_filter_sql = (
            "WHERE EXISTS (SELECT 1 FROM entity e1 WHERE e1.id = u.source_id) "
            "AND EXISTS (SELECT 1 FROM entity e2 WHERE e2.id = u.target_id)"
        )
    elif spec.name == "entity_vector":
        fk_filter_sql = "WHERE EXISTS (SELECT 1 FROM entity e WHERE e.id = u.entity_id)"
    elif spec.name == "entity_similarity":
        fk_filter_sql = (
            "WHERE EXISTS (SELECT 1 FROM entity e1 WHERE e1.id = u.source_id) "
            "AND EXISTS (SELECT 1 FROM entity e2 WHERE e2.id = u.target_id)"
        )

    insert_sql = (
        f"INSERT INTO {tbl_quoted} ({col_names_sql}) "
        f"SELECT {select_u_sql} "
        f"FROM unnest({unnest_params_sql}) AS u({unnest_alias_sql}) "
        f"{fk_filter_sql} "
        f"{conflict_clause}"
    )

    chunks = [df.slice(off, batch_size) for off in range(0, df.height, batch_size)]
    sem = asyncio.Semaphore(max(1, concurrency))

    async def _run_chunk(chunk: pl.DataFrame) -> int:
        args = [
            [_coerce_value_for_pg(v, c.kind) for v in chunk[c.name].to_list()]
            for c in pass1_cols
        ]
        async with sem, pool.acquire() as c:
            await _exec_pg_retry(c, insert_sql, *args)
        return chunk.height

    written_counts = await asyncio.gather(*(_run_chunk(ch) for ch in chunks))
    restored = sum(written_counts)

    if defer_self_fk and spec.self_fk_col is not None:
        fk_col = spec.self_fk_col
        pk_col = spec.primary_keys[0]
        non_null = df.filter(pl.col(fk_col).is_not_null())
        if non_null.height > 0:
            upd_sql = (
                f"UPDATE {tbl_quoted} AS t "
                f"SET {_quote_ident(fk_col)} = u.fk_val "
                f"FROM unnest($1::uuid[], $2::uuid[]) AS u(pk_val, fk_val) "
                f"WHERE t.{_quote_ident(pk_col)} = u.pk_val "
                f"AND EXISTS (SELECT 1 FROM {tbl_quoted} p WHERE p.{_quote_ident(pk_col)} = u.fk_val)"
            )
            fk_chunks = [
                non_null.slice(off, batch_size)
                for off in range(0, non_null.height, batch_size)
            ]

            async def _run_fk_chunk(chunk: pl.DataFrame) -> None:
                pk_vals = [uuid.UUID(str(v)) for v in chunk[pk_col].to_list()]
                fk_vals = [uuid.UUID(str(v)) for v in chunk[fk_col].to_list()]
                async with sem, pool.acquire() as c:
                    await _exec_pg_retry(c, upd_sql, pk_vals, fk_vals)

            await asyncio.gather(*(_run_fk_chunk(ch) for ch in fk_chunks))

    return restored


def _restore_db_sqlite(
    database_url: str,
    manifest: SnapshotManifest,
    frames: dict[str, pl.DataFrame],
    specs: list[SnapshotTableSpec],
    *,
    clear: bool,
    batch_size: int,
) -> dict[str, int]:
    db_path = _extract_sqlite_path(database_url)
    conn = sqlite3.connect(db_path)
    counts: dict[str, int] = {}
    try:
        cur = conn.cursor()
        existing_tables = {
            str(r[0])
            for r in cur.execute(
                "SELECT name FROM sqlite_master WHERE type='table'"
            ).fetchall()
        }
        if clear:
            for spec in reversed(specs):
                if spec.name in existing_tables:
                    cur.execute(f"DELETE FROM {_quote_ident(spec.name)}")

        for spec in specs:
            if spec.name not in existing_tables:
                counts[spec.name] = 0
                continue
            df = frames.get(spec.name)
            if df is None or df.height == 0:
                counts[spec.name] = 0
                continue
            tbl_cols = {
                str(r[1])
                for r in cur.execute(
                    f"PRAGMA table_info({_quote_ident(spec.name)})"
                ).fetchall()
            }
            active_cols = [c for c in spec.columns if c.name in tbl_cols]
            if not active_cols:
                counts[spec.name] = 0
                continue
            defer_self_fk = bool(spec.self_fk_col and spec.self_fk_col in tbl_cols)
            pass1_cols = (
                [c for c in active_cols if c.name != spec.self_fk_col]
                if defer_self_fk
                else active_cols
            )
            col_sql = ", ".join(_quote_ident(c.name) for c in pass1_cols)
            placeholders = ", ".join("?" for _ in pass1_cols)
            pk_sql = ", ".join(_quote_ident(pk) for pk in spec.primary_keys)
            pk_set = set(spec.primary_keys)
            upd_cols = [c for c in pass1_cols if c.name not in pk_set]
            conflict_sql = (
                "DO UPDATE SET "
                + ", ".join(
                    f"{_quote_ident(c.name)} = excluded.{_quote_ident(c.name)}"
                    for c in upd_cols
                )
                if upd_cols
                else "DO NOTHING"
            )
            sql = (
                f"INSERT INTO {_quote_ident(spec.name)} ({col_sql}) "
                f"VALUES ({placeholders}) ON CONFLICT({pk_sql}) {conflict_sql}"
            )
            total_written = 0
            for off in range(0, df.height, batch_size):
                chunk = df.slice(off, batch_size)
                rows = [
                    tuple(
                        _coerce_value_for_sqlite(r[c.name], c.kind) for c in pass1_cols
                    )
                    for r in chunk.iter_rows(named=True)
                ]
                cur.executemany(sql, rows)
                total_written += len(rows)

            if defer_self_fk and spec.self_fk_col is not None:
                fk_col = spec.self_fk_col
                pk_col = spec.primary_keys[0]
                non_null = df.filter(pl.col(fk_col).is_not_null())
                if non_null.height > 0:
                    upd = (
                        f"UPDATE {_quote_ident(spec.name)} "
                        f"SET {_quote_ident(fk_col)} = ? "
                        f"WHERE {_quote_ident(pk_col)} = ?"
                    )
                    pairs = [
                        (
                            _coerce_value_for_sqlite(r[fk_col], "uuid"),
                            _coerce_value_for_sqlite(r[pk_col], "uuid"),
                        )
                        for r in non_null.iter_rows(named=True)
                    ]
                    cur.executemany(upd, pairs)
            counts[spec.name] = total_written
        conn.commit()
    finally:
        conn.close()
    _ = manifest
    return counts


async def restore_db_snapshot(
    database_url: str,
    snapshots_dir: Path,
    *,
    version: str = "latest",
    clear: bool = False,
    batch_size: int = 1000,
    concurrency: int = 4,
    verify_checksums: bool = True,
    tables: Sequence[str] | None = None,
) -> RestoreStats:
    """Reproduce a full database from any checksummed versioned disk snapshot."""
    t0 = time.perf_counter()
    resolved = resolve_snapshot_version(snapshots_dir, version)
    manifest, frames = read_snapshot_tables(
        snapshots_dir,
        version=resolved,
        tables=tables,
        verify_checksums=verify_checksums,
    )
    specs = [
        s
        for s in SNAPSHOT_TABLE_SPECS
        if s.name in frames and (tables is None or s.name in set(tables))
    ]

    if database_url.startswith(("sqlite:///", "sqlite+aiosqlite:///")):
        counts = await asyncio.to_thread(
            _restore_db_sqlite,
            database_url,
            manifest,
            frames,
            specs,
            clear=clear,
            batch_size=batch_size,
        )
        return RestoreStats(
            version=manifest.version,
            format=manifest.format,
            tables_restored=counts,
            total_rows_restored=sum(counts.values()),
            duration_ms=round((time.perf_counter() - t0) * 1000.0, 2),
        )

    dsn = _normalize_asyncpg_dsn(database_url)
    pool_max = max(1, min(16, concurrency))
    pool = await asyncpg.create_pool(dsn, min_size=1, max_size=pool_max)
    counts = {}
    try:
        if clear:
            async with pool.acquire() as conn:
                existing_tables = {
                    str(r["table_name"])
                    for r in await conn.fetch(
                        "SELECT table_name FROM information_schema.tables WHERE table_schema = 'public'"
                    )
                }
                for spec in reversed(specs):
                    if spec.name in existing_tables:
                        await _exec_pg_retry(
                            conn, f"DELETE FROM {_quote_ident(spec.name)}"
                        )

        for spec in specs:
            counts[spec.name] = await _restore_table_pg(
                pool,
                spec,
                frames[spec.name],
                batch_size=batch_size,
                concurrency=pool_max,
            )
    finally:
        await pool.close()

    return RestoreStats(
        version=manifest.version,
        format=manifest.format,
        tables_restored=counts,
        total_rows_restored=sum(counts.values()),
        duration_ms=round((time.perf_counter() - t0) * 1000.0, 2),
    )
