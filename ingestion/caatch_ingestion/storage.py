"""Hive-partitioned append-only Parquet storage with Polars LazyFrame scans & compaction."""

import gzip
import json
import os
import shutil
from dataclasses import asdict, dataclass
from datetime import UTC, date, datetime
from pathlib import Path
from typing import Any

import polars as pl

from caatch_ingestion.schemas import (
    CATALOG_SCHEMA,
    CONNECTION_SCHEMA,
    ENTITY_SCHEMA,
    SOURCE_SCHEMA,
    empty_frame,
)
from caatch_ingestion.sources.base import WikipediaSummary
from caatch_ingestion.transform import TransformedDataset


@dataclass(frozen=True)
class CompactionStats:
    """Metrics produced by compacting Hive-partitioned Parquet tables."""

    files_before: int
    files_after: int
    entity_rows: int
    connection_rows: int
    source_rows: int


def _atomic_write_parquet(df: pl.DataFrame, path: Path) -> None:
    """Write a Polars DataFrame to Parquet atomically via temp file + os.replace."""
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp_path = path.with_suffix(".parquet.tmp")
    df.write_parquet(tmp_path, compression="zstd")
    os.replace(tmp_path, path)


def _parquet_files_under(root: Path) -> list[Path]:
    if not root.exists():
        return []
    return sorted(root.rglob("*.parquet"))


def _cast_to_schema(lf: pl.LazyFrame, schema: dict[str, pl.DataType]) -> pl.LazyFrame:
    """Normalize scanned Hive partition columns back to exact schema dtypes.

    Adds typed null literals for any newly introduced schema columns missing from
    older Parquet partitions so schema evolution stays backward-compatible.
    """
    existing_cols = set(lf.collect_schema().names())
    exprs = [
        (
            pl.col(col_name).cast(dtype)
            if col_name in existing_cols
            else pl.lit(None).cast(dtype).alias(col_name)
        )
        for col_name, dtype in schema.items()
    ]
    return lf.select(exprs)


class ParquetStore:
    """Manages raw JSONL.gz snapshots, Hive-partitioned Parquet tables, and catalog state."""

    def __init__(self, data_dir: Path) -> None:
        self.data_dir = data_dir
        self.raw_dir = data_dir / "raw"
        self.processed_dir = data_dir / "processed"
        self.entities_dir = self.processed_dir / "entities"
        self.connections_dir = self.processed_dir / "connections"
        self.sources_dir = self.processed_dir / "sources"
        self.state_dir = data_dir / "state"

    def ensure_dirs(self) -> None:
        self.raw_dir.mkdir(parents=True, exist_ok=True)
        self.entities_dir.mkdir(parents=True, exist_ok=True)
        self.connections_dir.mkdir(parents=True, exist_ok=True)
        self.sources_dir.mkdir(parents=True, exist_ok=True)
        self.state_dir.mkdir(parents=True, exist_ok=True)

    # ── Raw snapshots (Bronze layer) ──────────────────────────────────────────

    def save_raw_snapshot(
        self,
        source_name: str,
        raw_entities: dict[str, dict[str, Any]],
        wikipedia_summaries: dict[str, WikipediaSummary],
        metadata: dict[str, Any],
        *,
        run_id: str | None = None,
    ) -> Path:
        """Persist raw upstream payloads as gzipped JSONL for offline re-processing."""
        self.ensure_dirs()
        snapshot_id = run_id or datetime.now(UTC).strftime("%Y%m%dT%H%M%SZ")
        run_dir = self.raw_dir / source_name / snapshot_id
        run_dir.mkdir(parents=True, exist_ok=True)

        entities_path = run_dir / "entities.jsonl.gz"
        with gzip.open(entities_path, "wt", encoding="utf-8") as fh:
            for qid, payload in raw_entities.items():
                fh.write(
                    json.dumps(
                        {"requested_id": qid, "entity": payload}, ensure_ascii=False
                    )
                    + "\n"
                )

        wiki_path = run_dir / "wikipedia_summaries.jsonl.gz"
        with gzip.open(wiki_path, "wt", encoding="utf-8") as fh:
            for title, summary in wikipedia_summaries.items():
                record = asdict(summary)
                record["fetched_at"] = summary.fetched_at.isoformat()
                record["sitelink_title"] = title
                fh.write(json.dumps(record, ensure_ascii=False) + "\n")

        meta_path = run_dir / "run_metadata.json"
        meta_payload = {
            "run_id": snapshot_id,
            "source_name": source_name,
            "saved_at": datetime.now(UTC).isoformat(),
            "entity_count": len(raw_entities),
            "wikipedia_summary_count": len(wikipedia_summaries),
            **metadata,
        }
        meta_path.write_text(
            json.dumps(meta_payload, indent=2, ensure_ascii=False), encoding="utf-8"
        )
        return run_dir

    def load_raw_snapshot(
        self, run_dir: Path
    ) -> tuple[dict[str, dict[str, Any]], dict[str, WikipediaSummary], dict[str, Any]]:
        """Load raw Wikidata entities, Wikipedia summaries, and metadata from a snapshot."""
        raw_entities: dict[str, dict[str, Any]] = {}
        entities_path = run_dir / "entities.jsonl.gz"
        with gzip.open(entities_path, "rt", encoding="utf-8") as fh:
            for line in fh:
                if not line.strip():
                    continue
                rec = json.loads(line)
                raw_entities[rec["requested_id"]] = rec["entity"]

        wikipedia_summaries: dict[str, WikipediaSummary] = {}
        wiki_path = run_dir / "wikipedia_summaries.jsonl.gz"
        if wiki_path.exists():
            with gzip.open(wiki_path, "rt", encoding="utf-8") as fh:
                for line in fh:
                    if not line.strip():
                        continue
                    rec = json.loads(line)
                    sitelink_title = rec.pop("sitelink_title", rec["title"])
                    rec["fetched_at"] = datetime.fromisoformat(rec["fetched_at"])
                    wikipedia_summaries[sitelink_title] = WikipediaSummary(**rec)

        meta_path = run_dir / "run_metadata.json"
        metadata: dict[str, Any] = (
            json.loads(meta_path.read_text(encoding="utf-8"))
            if meta_path.exists()
            else {}
        )
        return raw_entities, wikipedia_summaries, metadata

    def latest_raw_snapshot(self, source_name: str = "wikidata") -> Path | None:
        """Return the most recent raw snapshot directory for a source."""
        source_dir = self.raw_dir / source_name
        if not source_dir.exists():
            return None
        dirs = sorted(p for p in source_dir.iterdir() if p.is_dir())
        return dirs[-1] if dirs else None

    # ── Catalog state ─────────────────────────────────────────────────────────

    def read_catalog(self) -> pl.DataFrame:
        path = self.state_dir / "catalog.parquet"
        if not path.exists():
            return empty_frame(CATALOG_SCHEMA)
        return pl.read_parquet(path)

    def _upsert_catalog(self, incoming_catalog: pl.DataFrame) -> pl.DataFrame:
        existing = self.read_catalog()
        if existing.height == 0 and incoming_catalog.height == 0:
            merged = empty_frame(CATALOG_SCHEMA)
        else:
            merged = (
                pl.concat([existing, incoming_catalog])
                .sort("last_fetched_at")
                .unique(subset=["source_name", "external_id"], keep="last")
                .sort(["source_name", "external_id"])
            )
        _atomic_write_parquet(merged, self.state_dir / "catalog.parquet")
        return merged

    def _missing_entity_ids_lf(self) -> pl.LazyFrame:
        catalog = self.read_catalog()
        if catalog.height == 0:
            return empty_frame({"id": pl.Utf8()}).lazy()
        return (
            catalog.lazy()
            .filter(pl.col("status") == "missing")
            .select(pl.col("entity_id").alias("id"))
        )

    # ── Hive-partitioned LazyFrame readers (Silver/Gold layer) ────────────────

    def scan_entities(
        self,
        *,
        entity_type: str | None = None,
        ingest_date: date | None = None,
        deduplicate: bool = True,
    ) -> pl.LazyFrame:
        """Lazily scan Hive-partitioned entity Parquet files with partition pruning."""
        files = _parquet_files_under(self.entities_dir)
        if not files:
            return empty_frame(ENTITY_SCHEMA).lazy()

        entity_file_schema = {
            k: v
            for k, v in ENTITY_SCHEMA.items()
            if k not in {"entity_type", "ingest_date"}
        }
        lf = pl.scan_parquet(
            str(self.entities_dir / "**" / "*.parquet"),
            hive_partitioning=True,
            schema=entity_file_schema,
            hive_schema={
                "entity_type": ENTITY_SCHEMA["entity_type"],
                "ingest_date": ENTITY_SCHEMA["ingest_date"],
            },
            missing_columns="insert",
            extra_columns="ignore",
        )
        lf = _cast_to_schema(lf, ENTITY_SCHEMA)

        if entity_type is not None:
            lf = lf.filter(pl.col("entity_type") == entity_type)
        if ingest_date is not None:
            lf = lf.filter(pl.col("ingest_date") == ingest_date)

        missing_lf = self._missing_entity_ids_lf()
        lf = lf.join(missing_lf, on="id", how="anti")

        if deduplicate:
            lf = lf.sort("updated_at").unique(subset=["id"], keep="last")
        return lf.sort(["entity_type", "name"])

    def scan_connections(
        self,
        *,
        ingest_date: date | None = None,
        deduplicate: bool = True,
    ) -> pl.LazyFrame:
        """Lazily scan Hive-partitioned connections and prune dangling edges."""
        files = _parquet_files_under(self.connections_dir)
        if not files:
            return empty_frame(CONNECTION_SCHEMA).lazy()

        conn_file_schema = {
            k: v for k, v in CONNECTION_SCHEMA.items() if k != "ingest_date"
        }
        lf = pl.scan_parquet(
            str(self.connections_dir / "**" / "*.parquet"),
            hive_partitioning=True,
            schema=conn_file_schema,
            hive_schema={"ingest_date": CONNECTION_SCHEMA["ingest_date"]},
            missing_columns="insert",
            extra_columns="ignore",
        )
        lf = _cast_to_schema(lf, CONNECTION_SCHEMA)
        if ingest_date is not None:
            lf = lf.filter(pl.col("ingest_date") == ingest_date)

        if deduplicate:
            lf = lf.sort("updated_at").unique(subset=["id"], keep="last")

        active_ids = self.scan_entities(deduplicate=True).select("id")
        lf = lf.join(active_ids, left_on="source_id", right_on="id", how="semi").join(
            active_ids, left_on="target_id", right_on="id", how="semi"
        )
        return lf.sort(["label", "source_id", "target_id"])

    def scan_sources(
        self,
        *,
        ingest_date: date | None = None,
        deduplicate: bool = True,
    ) -> pl.LazyFrame:
        """Lazily scan Hive-partitioned provenance sources and prune dangling links."""
        files = _parquet_files_under(self.sources_dir)
        if not files:
            return empty_frame(SOURCE_SCHEMA).lazy()

        source_file_schema = {
            k: v for k, v in SOURCE_SCHEMA.items() if k != "ingest_date"
        }
        lf = pl.scan_parquet(
            str(self.sources_dir / "**" / "*.parquet"),
            hive_partitioning=True,
            schema=source_file_schema,
            hive_schema={"ingest_date": SOURCE_SCHEMA["ingest_date"]},
            missing_columns="insert",
            extra_columns="ignore",
        )
        lf = _cast_to_schema(lf, SOURCE_SCHEMA)
        if ingest_date is not None:
            lf = lf.filter(pl.col("ingest_date") == ingest_date)

        if deduplicate:
            lf = lf.sort("fetched_at").unique(subset=["id"], keep="last")

        valid_targets = pl.concat(
            [
                self.scan_entities(deduplicate=True).select(
                    pl.col("id").alias("target_id")
                ),
                self.scan_connections(deduplicate=True).select(
                    pl.col("id").alias("target_id")
                ),
            ]
        ).unique()
        lf = lf.join(valid_targets, on="target_id", how="semi")
        return lf.sort(["target_type", "target_id", "source_name", "url"])

    def read_dataset(self) -> TransformedDataset:
        """Collect the current deduplicated Parquet dataset using Polars streaming."""
        return TransformedDataset(
            entities=self.scan_entities().collect(),
            connections=self.scan_connections().collect(),
            sources=self.scan_sources().collect(),
            catalog=self.read_catalog(),
        )

    def partition_file_counts(self) -> dict[str, int]:
        return {
            "entities": len(_parquet_files_under(self.entities_dir)),
            "connections": len(_parquet_files_under(self.connections_dir)),
            "sources": len(_parquet_files_under(self.sources_dir)),
        }

    # ── Append-only partitioned writes (O(batch) instead of O(full history)) ──

    def _write_partitioned_entities(
        self, df: pl.DataFrame, root: Path, part_name: str
    ) -> None:
        if df.height == 0:
            return
        for keys, part_df in df.partition_by(
            ["entity_type", "ingest_date"], as_dict=True
        ).items():
            etype, idate = keys
            out_dir = root / f"entity_type={etype}" / f"ingest_date={idate}"
            _atomic_write_parquet(part_df, out_dir / f"{part_name}.parquet")

    def _write_partitioned_by_date(
        self, df: pl.DataFrame, root: Path, part_name: str
    ) -> None:
        if df.height == 0:
            return
        for (idate,), part_df in df.partition_by(["ingest_date"], as_dict=True).items():
            out_dir = root / f"ingest_date={idate}"
            _atomic_write_parquet(part_df, out_dir / f"{part_name}.parquet")

    def append_batch_only(
        self,
        incoming: TransformedDataset,
        *,
        run_id: str | None = None,
    ) -> None:
        """Append incoming micro-batch to Hive-partitioned Parquet in O(batch) RAM."""
        self.ensure_dirs()
        part_name = f"part-{run_id or datetime.now(UTC).strftime('%Y%m%dT%H%M%S%fZ')}"

        self._write_partitioned_entities(
            incoming.entities, self.entities_dir, part_name
        )
        self._write_partitioned_by_date(
            incoming.connections, self.connections_dir, part_name
        )
        self._write_partitioned_by_date(incoming.sources, self.sources_dir, part_name)
        if incoming.catalog.height > 0:
            self._upsert_catalog(incoming.catalog)

    def append_batch(
        self,
        incoming: TransformedDataset,
        *,
        run_id: str | None = None,
    ) -> TransformedDataset:
        """Append only the incoming batch into Hive-partitioned Parquet files (O(batch))."""
        self.append_batch_only(incoming, run_id=run_id)
        return self.read_dataset()

    def prune_raw_snapshots(
        self, *, max_age_days: float = 14.0, keep_latest: int = 3
    ) -> int:
        """Delete old raw snapshot directories beyond retention to cap disk usage."""
        if not self.raw_dir.exists():
            return 0
        cutoff_ts = datetime.now(UTC).timestamp() - (max_age_days * 86400.0)
        removed = 0
        for source_dir in self.raw_dir.iterdir():
            if not source_dir.is_dir():
                continue
            snaps = sorted(p for p in source_dir.iterdir() if p.is_dir())
            candidates = snaps[:-keep_latest] if keep_latest > 0 else snaps
            for snap in candidates:
                if snap.stat().st_mtime < cutoff_ts:
                    shutil.rmtree(snap, ignore_errors=True)
                    removed += 1
        return removed

    def write_dataset(
        self,
        dataset: TransformedDataset,
        *,
        part_name: str = "part-compacted",
    ) -> None:
        """Atomically replace all Hive-partitioned Parquet files with `dataset`."""
        self.ensure_dirs()
        staging = (
            self.data_dir
            / f".processed_staging_{datetime.now(UTC).strftime('%Y%m%dT%H%M%S%fZ')}"
        )
        staging_entities = staging / "entities"
        staging_conns = staging / "connections"
        staging_sources = staging / "sources"
        staging_entities.mkdir(parents=True, exist_ok=True)
        staging_conns.mkdir(parents=True, exist_ok=True)
        staging_sources.mkdir(parents=True, exist_ok=True)

        self._write_partitioned_entities(dataset.entities, staging_entities, part_name)
        self._write_partitioned_by_date(dataset.connections, staging_conns, part_name)
        self._write_partitioned_by_date(dataset.sources, staging_sources, part_name)

        for target_dir, staged_dir in [
            (self.entities_dir, staging_entities),
            (self.connections_dir, staging_conns),
            (self.sources_dir, staging_sources),
        ]:
            if target_dir.exists():
                shutil.rmtree(target_dir)
            shutil.move(str(staged_dir), str(target_dir))

        if staging.exists():
            shutil.rmtree(staging)

        _atomic_write_parquet(dataset.catalog, self.state_dir / "catalog.parquet")

    def compact(self) -> CompactionStats:
        """Deduplicate all partitions lazily, prune tombstones, and rewrite compact files."""
        counts_before = self.partition_file_counts()
        files_before = sum(counts_before.values())

        deduped = self.read_dataset()
        self.write_dataset(deduped, part_name="part-compacted")

        counts_after = self.partition_file_counts()
        files_after = sum(counts_after.values())

        return CompactionStats(
            files_before=files_before,
            files_after=files_after,
            entity_rows=deduped.entities.height,
            connection_rows=deduped.connections.height,
            source_rows=deduped.sources.height,
        )
