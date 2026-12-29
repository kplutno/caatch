"""Offline disk-backed (Parquet / JSONL) implementations for all Caatch pipelines.

Allows every analytical & maintenance pipeline (`precompute`, `refresh-weights`,
`deduplicate`, `compute-similarities`, `promote-publications`, `enrich-descriptions`,
`quality-check`, and `ingest`) to execute either against CockroachDB (`--target cockroach`),
completely offline against versioned disk snapshots (`--target parquet` / `--target jsonl` /
`--target disk`), or against BOTH (`--target both`, executing in CockroachDB and saving a
new checksummed disk version).
"""

from __future__ import annotations

import json
import math
import re
import time
import unicodedata
import uuid
from collections import Counter, defaultdict
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any, Literal
from urllib.parse import urlparse

import numpy as np
import polars as pl

from caatch_pipelines.embeddings import (
    EmbeddingProvider,
    format_embedding_text,
    get_default_embedder,
)
from caatch_pipelines.ids import connection_uuid, entity_uuid
from caatch_pipelines.parent_events import (
    build_parent_description,
    build_storyline_i18n_json,
    classify_event_scope,
    classify_event_size,
    cluster_active_events_to_parents,
    cluster_person_leaf_events_multilingual,
    synthesize_storyline_title,
)
from caatch_pipelines.snapshot import (
    SNAPSHOT_TABLE_BY_NAME,
    DiskFormat,
    SnapshotManifest,
    read_snapshot_tables,
    write_snapshot_tables,
)
from caatch_pipelines.storage import ParquetStore
from caatch_pipelines.storyline_llm import (
    StorylineLLMConfig,
    StorylineNamingInput,
    build_storyline_llm_provider,
)
from caatch_pipelines.text_utils import clean_display_text

StorageMode = Literal["cockroach", "disk", "both"]
VALID_TARGETS: tuple[str, ...] = ("cockroach", "parquet", "jsonl", "disk", "both")

_PLACEHOLDER_DESC_RE = re.compile(
    r"^(?:public figure mentioned in|mentioned in news|auto-extracted|gdelt event|unknown)\b",
    re.IGNORECASE,
)


def resolve_storage_target(
    target: str | None, fmt: str | None = None
) -> tuple[StorageMode, DiskFormat]:
    """Normalize CLI `--target` + `--format` into `(storage_mode, disk_format)`."""
    raw_target = (target or "cockroach").strip().lower()
    raw_fmt = (fmt or "parquet").strip().lower()

    if raw_target not in VALID_TARGETS:
        raise ValueError(
            f"Unsupported --target {target!r}. Choose from {', '.join(VALID_TARGETS)}."
        )
    if raw_fmt not in ("parquet", "jsonl"):
        raise ValueError(f"Unsupported --format {fmt!r}. Choose 'parquet' or 'jsonl'.")

    if raw_target == "cockroach":
        return "cockroach", raw_fmt  # type: ignore[return-value]
    if raw_target == "parquet":
        return "disk", "parquet"
    if raw_target == "jsonl":
        return "disk", "jsonl"
    if raw_target == "disk":
        return "disk", raw_fmt  # type: ignore[return-value]
    return "both", raw_fmt  # type: ignore[return-value]


_LATIN_TRANSLIT = str.maketrans(
    {
        "ł": "l",
        "Ł": "l",
        "đ": "d",
        "Đ": "d",
        "ø": "o",
        "Ø": "o",
        "ß": "ss",
        "æ": "ae",
        "Æ": "ae",
        "œ": "oe",
        "Œ": "oe",
    }
)


def _normalize_name_key(name: str) -> str:
    folded = (
        unicodedata.normalize("NFKD", (name or "").translate(_LATIN_TRANSLIT))
        .encode("ascii", "ignore")
        .decode("ascii")
        .lower()
    )
    return re.sub(r"\s+", " ", re.sub(r"[^a-z0-9\s]", " ", folded)).strip()


def _upsert_frame_by_pk(
    base_df: pl.DataFrame,
    delta_df: pl.DataFrame,
    table_name: str,
) -> pl.DataFrame:
    spec = SNAPSHOT_TABLE_BY_NAME[table_name]
    schema = spec.polars_schema()
    if base_df.height == 0:
        return delta_df
    if delta_df.height == 0:
        return base_df
    combined = pl.concat([base_df, delta_df], how="vertical")
    return (
        combined.unique(subset=list(spec.primary_keys), keep="last").select(
            [pl.col(c.name).cast(c.polars_dtype) for c in spec.columns]
        )
        if combined.height > 0
        else pl.DataFrame(schema=schema)
    )


def materialize_processed_to_snapshot(
    store: ParquetStore,
    *,
    snapshots_dir: Path | None = None,
    version: str | None = None,
    fmt: DiskFormat = "parquet",
    source_pipeline: str = "ingest",
    merge_with_latest: bool = True,
) -> SnapshotManifest:
    """Convert `ParquetStore` processed partitions into a versioned full-schema disk snapshot."""
    sdir = snapshots_dir or (store.data_dir / "snapshots")
    ds = store.read_dataset()
    now = datetime.now(UTC).replace(tzinfo=None)

    parent_ver: str | None = None
    alembic_rev: str | None = None
    base_frames: dict[str, pl.DataFrame] = {}
    if merge_with_latest and (sdir / "LATEST").exists():
        try:
            prev_manifest, base_frames = read_snapshot_tables(sdir, version="latest")
            parent_ver = prev_manifest.version
            alembic_rev = prev_manifest.alembic_revision
        except FileNotFoundError:
            base_frames = {}

    # Align entities
    ent_rows: list[dict[str, Any]] = [
        {
            "id": str(r["id"]),
            "type": str(r["entity_type"]),
            "external_id": r.get("external_id"),
            "name": str(r["name"]),
            "description": r.get("description"),
            "occurred_at": r.get("occurred_at"),
            "ended_at": r.get("ended_at"),
            "ingested_at": r.get("ingested_at") or now,
            "origin": "ingested",
            "connection_count": 0,
            "relevance_score": 0.0,
            "country_code": r.get("country_code"),
            "country_name": r.get("country_name"),
            "region": r.get("region"),
            "city": r.get("city"),
            "latitude": r.get("latitude"),
            "longitude": r.get("longitude"),
            "place_kind": r.get("place_kind"),
            "url": r.get("url"),
            "publisher": r.get("publisher"),
            "published_at": r.get("published_at"),
            "source_updated_at": r.get("source_updated_at"),
            "media_leaning": None,
            "media_reliability": None,
            "media_hidden": False,
            "is_fictional": False,
            "is_journalist": bool(r.get("is_journalist") or False),
            "is_parent_event": False,
            "parent_event_id": None,
            "event_size": None,
            "event_scope": None,
            "subevent_count": 0,
            "i18n_json": None,
        }
        for r in ds.entities.iter_rows(named=True)
    ]
    ent_spec = SNAPSHOT_TABLE_BY_NAME["entity"]
    ent_delta = (
        pl.DataFrame(ent_rows, schema=ent_spec.polars_schema())
        if ent_rows
        else pl.DataFrame(schema=ent_spec.polars_schema())
    )
    merged_entities = _upsert_frame_by_pk(
        base_frames.get("entity", pl.DataFrame(schema=ent_spec.polars_schema())),
        ent_delta,
        "entity",
    )

    ent_type_map = {
        str(r["id"]): (str(r["type"]), r["occurred_at"])
        for r in merged_entities.select("id", "type", "occurred_at").iter_rows(
            named=True
        )
    }

    conn_rows: list[dict[str, Any]] = []
    for r in ds.connections.iter_rows(named=True):
        sid = str(r["source_id"])
        tid = str(r["target_id"])
        if sid not in ent_type_map or tid not in ent_type_map:
            continue
        stype, socc = ent_type_map[sid]
        ttype, tocc = ent_type_map[tid]
        conn_rows.append(
            {
                "id": str(r["id"]),
                "source_id": sid,
                "target_id": tid,
                "source_type": stype,
                "target_type": ttype,
                "effective_at": r.get("start_time") or tocc or socc,
                "label": str(r["label"]),
                "description": r.get("description"),
                "start_time": r.get("start_time"),
                "end_time": r.get("end_time"),
                "origin": "ingested",
                "freshness": 0.5,
                "weight": 0.5,
                "smart_rank_score": 0.0,
                "weight_updated_at": None,
            }
        )
    conn_spec = SNAPSHOT_TABLE_BY_NAME["connection"]
    conn_delta = (
        pl.DataFrame(conn_rows, schema=conn_spec.polars_schema())
        if conn_rows
        else pl.DataFrame(schema=conn_spec.polars_schema())
    )
    merged_conns = _upsert_frame_by_pk(
        base_frames.get("connection", pl.DataFrame(schema=conn_spec.polars_schema())),
        conn_delta,
        "connection",
    )

    src_rows: list[dict[str, Any]] = []
    for r in ds.sources.iter_rows(named=True):
        fetched = r.get("fetched_at")
        if isinstance(fetched, datetime):
            fetched = fetched.replace(tzinfo=None)
        src_rows.append(
            {
                "id": str(r["id"]),
                "target_type": str(r["target_type"]),
                "target_id": str(r["target_id"]),
                "source_name": str(r["source_name"]),
                "external_id": str(r["external_id"]),
                "url": str(r["url"]),
                "title": r.get("title"),
                "revision_id": r.get("revision_id"),
                "published_at": r.get("published_at"),
                "source_updated_at": r.get("source_updated_at"),
                "fetched_at": fetched or now,
            }
        )
    src_spec = SNAPSHOT_TABLE_BY_NAME["source_reference"]
    src_delta = (
        pl.DataFrame(src_rows, schema=src_spec.polars_schema())
        if src_rows
        else pl.DataFrame(schema=src_spec.polars_schema())
    )
    merged_sources = _upsert_frame_by_pk(
        base_frames.get(
            "source_reference", pl.DataFrame(schema=src_spec.polars_schema())
        ),
        src_delta,
        "source_reference",
    )

    out_frames = dict(base_frames)
    out_frames["entity"] = merged_entities
    out_frames["connection"] = merged_conns
    out_frames["source_reference"] = merged_sources

    return write_snapshot_tables(
        sdir,
        out_frames,
        version=version,
        fmt=fmt,
        source_pipeline=source_pipeline,
        parent_version=parent_ver,
        alembic_revision=alembic_rev,
    )


# ── Offline Disk Pipelines ────────────────────────────────────────────────────


def run_refresh_weights_on_disk(
    snapshots_dir: Path,
    *,
    input_version: str = "latest",
    output_version: str | None = None,
    fmt: DiskFormat = "parquet",
) -> tuple[dict[str, Any], SnapshotManifest]:
    """Compute link freshness, weights, and entity relevance scores 100% offline on disk."""
    t0 = time.perf_counter()
    manifest, frames = read_snapshot_tables(snapshots_dir, version=input_version)
    now = datetime.now(UTC).replace(tzinfo=None)

    entities_df = frames["entity"]
    conns_df = frames["connection"]
    outlets_df = frames.get(
        "media_outlet",
        pl.DataFrame(schema=SNAPSHOT_TABLE_BY_NAME["media_outlet"].polars_schema()),
    )

    reliability_by_domain: dict[str, float] = {
        str(r["domain"]).lower(): float(r["reliability_score"])
        for r in outlets_df.select("domain", "reliability_score").iter_rows(named=True)
    }
    entity_meta: dict[str, dict[str, Any]] = {
        str(r["id"]): r for r in entities_df.iter_rows(named=True)
    }

    # Count mentions per target event for corroboration scaling
    event_mention_counts: Counter[str] = Counter()
    for r in conns_df.select("source_type", "target_id", "label").iter_rows(named=True):
        if r["source_type"] == "publication" or r["label"] == "MENTIONS":
            event_mention_counts[str(r["target_id"])] += 1

    updated_conn_rows: list[dict[str, Any]] = []
    entity_conn_counts: Counter[str] = Counter()
    entity_rel_scores: dict[str, float] = defaultdict(float)

    for r in conns_df.iter_rows(named=True):
        sid = str(r["source_id"])
        tid = str(r["target_id"])
        src_ent = entity_meta.get(sid)
        dst_ent = entity_meta.get(tid)
        eff = r.get("effective_at") or r.get("start_time")
        if eff is None and dst_ent is not None:
            eff = dst_ent.get("occurred_at") or dst_ent.get("published_at")
        if eff is None and src_ent is not None:
            eff = src_ent.get("occurred_at") or src_ent.get("published_at")

        if isinstance(eff, datetime):
            age_days = max(
                0.0, (now - eff.replace(tzinfo=None)).total_seconds() / 86400.0
            )
            fresh = round(math.exp(-age_days / 21.0), 4)
        else:
            fresh = 0.25

        # Exclude journalist AUTHORED links from boosting entity relevance weights
        is_journalist_link = bool(
            r.get("label") == "AUTHORED"
            or (src_ent and src_ent.get("is_journalist"))
            or (dst_ent and dst_ent.get("is_journalist"))
        )

        rel_mult = 1.0
        if src_ent and src_ent.get("type") == "publication":
            if src_ent.get("media_reliability") is not None:
                rel_mult = 0.5 + float(src_ent["media_reliability"])
            elif src_ent.get("url"):
                dom = urlparse(str(src_ent["url"])).netloc.lower().removeprefix("www.")
                if dom in reliability_by_domain:
                    rel_mult = 0.5 + reliability_by_domain[dom]

        corrob = 1.0 + math.log1p(event_mention_counts.get(tid, 0)) * 0.4
        weight = (
            0.0
            if is_journalist_link
            else round(min(25.0, (0.4 + fresh * 2.2) * rel_mult * corrob), 4)
        )
        smart_rank = round(weight * (0.65 + 0.35 * fresh), 4)

        row_copy = dict(r)
        row_copy["effective_at"] = eff
        row_copy["freshness"] = fresh
        row_copy["weight"] = weight
        row_copy["smart_rank_score"] = smart_rank
        row_copy["weight_updated_at"] = now
        updated_conn_rows.append(row_copy)

        entity_conn_counts[sid] += 1
        entity_conn_counts[tid] += 1
        if not is_journalist_link:
            entity_rel_scores[sid] += weight
            entity_rel_scores[tid] += weight

    conn_spec = SNAPSHOT_TABLE_BY_NAME["connection"]
    new_conns_df = (
        pl.DataFrame(updated_conn_rows, schema=conn_spec.polars_schema())
        if updated_conn_rows
        else pl.DataFrame(schema=conn_spec.polars_schema())
    )

    updated_ent_rows: list[dict[str, Any]] = []
    for r in entities_df.iter_rows(named=True):
        eid = str(r["id"])
        row_copy = dict(r)
        row_copy["connection_count"] = entity_conn_counts.get(eid, 0)
        row_copy["relevance_score"] = round(entity_rel_scores.get(eid, 0.0), 4)
        updated_ent_rows.append(row_copy)
    ent_spec = SNAPSHOT_TABLE_BY_NAME["entity"]
    new_ents_df = (
        pl.DataFrame(updated_ent_rows, schema=ent_spec.polars_schema())
        if updated_ent_rows
        else pl.DataFrame(schema=ent_spec.polars_schema())
    )

    frames["entity"] = new_ents_df
    frames["connection"] = new_conns_df
    out_manifest = write_snapshot_tables(
        snapshots_dir,
        frames,
        version=output_version,
        fmt=fmt,
        source_pipeline="refresh_weights",
        parent_version=manifest.version,
        alembic_revision=manifest.alembic_revision,
    )
    stats = {
        "mode": f"disk:{fmt}",
        "links_processed": new_conns_df.height,
        "links_updated": new_conns_df.height,
        "entities_updated": new_ents_df.height,
        "batches": 1,
        "duration_ms": round((time.perf_counter() - t0) * 1000.0, 2),
        "snapshot_version": out_manifest.version,
    }
    return stats, out_manifest


def run_deduplicate_on_disk(
    snapshots_dir: Path,
    *,
    input_version: str = "latest",
    output_version: str | None = None,
    fmt: DiskFormat = "parquet",
    entity_type: str | None = None,
    dry_run: bool = False,
    max_merges: int = 500,
) -> tuple[dict[str, Any], SnapshotManifest | None]:
    """Run conservative exact-normalized entity deduplication + alias recording offline on disk."""
    t0 = time.perf_counter()
    manifest, frames = read_snapshot_tables(snapshots_dir, version=input_version)
    now = datetime.now(UTC).replace(tzinfo=None)

    entities_df = frames["entity"]
    conns_df = frames["connection"]
    sources_df = frames["source_reference"]
    aliases_df = frames["entity_alias"]

    buckets: dict[tuple[str, str], list[dict[str, Any]]] = defaultdict(list)
    for r in entities_df.iter_rows(named=True):
        etype = str(r["type"])
        if entity_type and etype != entity_type:
            continue
        if r.get("is_parent_event"):
            continue
        key = _normalize_name_key(str(r["name"]))
        if len(key) < 3:
            continue
        buckets[(etype, key)].append(r)

    alias_to_canonical: dict[str, str] = {}
    new_alias_rows: list[dict[str, Any]] = []
    clusters_found = 0
    for (etype, _key), rows in buckets.items():
        if len(rows) < 2:
            continue
        # Geo veto: do not merge same-name entities explicitly located in different countries
        by_country: dict[str, list[dict[str, Any]]] = defaultdict(list)
        for row in rows:
            by_country[str(row.get("country_code") or "").upper()].append(row)
        for group in by_country.values():
            if len(group) < 2:
                continue
            clusters_found += 1
            group.sort(
                key=lambda x: (
                    x.get("origin") == "manual",
                    bool(x.get("external_id")),
                    int(x.get("connection_count") or 0),
                    len(str(x.get("description") or "")),
                ),
                reverse=True,
            )
            canonical = group[0]
            cid = str(canonical["id"])
            for dup in group[1:]:
                if len(alias_to_canonical) >= max_merges:
                    break
                if dup.get("origin") == "manual":
                    continue
                aid = str(dup["id"])
                alias_to_canonical[aid] = cid
                new_alias_rows.append(
                    {
                        "alias_id": aid,
                        "canonical_id": cid,
                        "entity_type": etype,
                        "reason": "disk_dedup_merge",
                        "merged_at": now,
                    }
                )
        if len(alias_to_canonical) >= max_merges:
            break

    if dry_run or not alias_to_canonical:
        return (
            {
                "dry_run": dry_run,
                "candidates_evaluated": entities_df.height,
                "clusters_found": clusters_found,
                "entities_merged": len(alias_to_canonical),
                "connections_relinked": 0,
                "sources_relinked": 0,
                "duration_ms": round((time.perf_counter() - t0) * 1000.0, 2),
                "snapshot_version": manifest.version,
            },
            None,
        )

    dropped_ids = set(alias_to_canonical.keys())
    kept_entities = entities_df.filter(~pl.col("id").is_in(list(dropped_ids)))

    relinked_conns = 0
    new_conn_rows: list[dict[str, Any]] = []
    seen_conn_keys: set[tuple[str, str, str]] = set()
    for r in conns_df.iter_rows(named=True):
        sid = alias_to_canonical.get(str(r["source_id"]), str(r["source_id"]))
        tid = alias_to_canonical.get(str(r["target_id"]), str(r["target_id"]))
        if sid == tid:
            continue
        if sid != str(r["source_id"]) or tid != str(r["target_id"]):
            relinked_conns += 1
        ckey = (sid, tid, str(r["label"]))
        if ckey in seen_conn_keys:
            continue
        seen_conn_keys.add(ckey)
        rc = dict(r)
        rc["source_id"] = sid
        rc["target_id"] = tid
        new_conn_rows.append(rc)

    relinked_sources = 0
    new_src_rows: list[dict[str, Any]] = []
    for r in sources_df.iter_rows(named=True):
        tid = str(r["target_id"])
        mapped = alias_to_canonical.get(tid, tid)
        if mapped != tid:
            relinked_sources += 1
        rc = dict(r)
        rc["target_id"] = mapped
        new_src_rows.append(rc)

    alias_spec = SNAPSHOT_TABLE_BY_NAME["entity_alias"]
    alias_delta = pl.DataFrame(new_alias_rows, schema=alias_spec.polars_schema())
    frames["entity"] = kept_entities
    frames["connection"] = (
        pl.DataFrame(
            new_conn_rows, schema=SNAPSHOT_TABLE_BY_NAME["connection"].polars_schema()
        )
        if new_conn_rows
        else pl.DataFrame(schema=SNAPSHOT_TABLE_BY_NAME["connection"].polars_schema())
    )
    frames["source_reference"] = (
        pl.DataFrame(
            new_src_rows,
            schema=SNAPSHOT_TABLE_BY_NAME["source_reference"].polars_schema(),
        )
        if new_src_rows
        else pl.DataFrame(
            schema=SNAPSHOT_TABLE_BY_NAME["source_reference"].polars_schema()
        )
    )
    frames["entity_alias"] = _upsert_frame_by_pk(
        aliases_df, alias_delta, "entity_alias"
    )

    out_manifest = write_snapshot_tables(
        snapshots_dir,
        frames,
        version=output_version,
        fmt=fmt,
        source_pipeline="deduplicate",
        parent_version=manifest.version,
        alembic_revision=manifest.alembic_revision,
    )
    return (
        {
            "dry_run": False,
            "candidates_evaluated": entities_df.height,
            "clusters_found": clusters_found,
            "entities_merged": len(alias_to_canonical),
            "connections_relinked": relinked_conns,
            "sources_relinked": relinked_sources,
            "duration_ms": round((time.perf_counter() - t0) * 1000.0, 2),
            "snapshot_version": out_manifest.version,
        },
        out_manifest,
    )


def run_compute_similarities_on_disk(
    snapshots_dir: Path,
    *,
    input_version: str = "latest",
    output_version: str | None = None,
    fmt: DiskFormat = "parquet",
    top_k: int = 15,
    min_score: float = 0.10,
) -> tuple[dict[str, Any], SnapshotManifest]:
    """Compute Top-K person similarities via shared neighbors & geography offline on disk."""
    t0 = time.perf_counter()
    manifest, frames = read_snapshot_tables(snapshots_dir, version=input_version)
    now = datetime.now(UTC).replace(tzinfo=None)

    entities_df = frames["entity"]
    conns_df = frames["connection"]

    people: dict[str, dict[str, Any]] = {
        str(r["id"]): r
        for r in entities_df.filter(
            (pl.col("type") == "person") & (~pl.col("is_journalist").fill_null(False))
        ).iter_rows(named=True)
    }
    ent_types = {
        str(r["id"]): str(r["type"])
        for r in entities_df.select("id", "type").iter_rows(named=True)
    }

    person_neighbors: dict[str, dict[str, set[str]]] = {
        pid: {"event": set(), "organization": set(), "place": set()} for pid in people
    }
    neighbor_to_people: dict[str, set[str]] = defaultdict(set)

    for r in conns_df.select("source_id", "target_id").iter_rows(named=True):
        s = str(r["source_id"])
        t = str(r["target_id"])
        if s in person_neighbors:
            tt = ent_types.get(t, "")
            if tt in ("event", "organization", "place"):
                person_neighbors[s][tt].add(t)
                neighbor_to_people[t].add(s)
        if t in person_neighbors:
            st = ent_types.get(s, "")
            if st in ("event", "organization", "place"):
                person_neighbors[t][st].add(s)
                neighbor_to_people[s].add(t)

    sim_rows: list[dict[str, Any]] = []
    for pid, pdata in people.items():
        nb = person_neighbors[pid]
        all_nb = nb["event"] | nb["organization"] | nb["place"]
        cands: set[str] = set()
        for n in all_nb:
            cands.update(neighbor_to_people.get(n, ()))
        cands.discard(pid)
        scored: list[tuple[float, dict[str, Any]]] = []
        p_cc = (pdata.get("country_code") or "").upper()
        for other_id in cands:
            o_nb = person_neighbors[other_id]
            sh_ev = len(nb["event"] & o_nb["event"])
            sh_org = len(nb["organization"] & o_nb["organization"])
            sh_pl = len(nb["place"] & o_nb["place"])
            o_all = o_nb["event"] | o_nb["organization"] | o_nb["place"]
            union_sz = len(all_nb | o_all)
            graph_score = (sh_ev * 1.5 + sh_org * 1.2 + sh_pl * 0.8) / max(
                1.0, union_sz
            )
            graph_score = min(1.0, graph_score)
            o_cc = (people[other_id].get("country_code") or "").upper()
            geo_score = 1.0 if (p_cc and p_cc == o_cc) else 0.0
            total = round(min(1.0, graph_score * 0.8 + geo_score * 0.2), 4)
            if total < min_score:
                continue
            reasons: list[str] = []
            if sh_ev:
                reasons.append(f"{sh_ev} shared event(s)")
            if sh_org:
                reasons.append(f"{sh_org} shared organization(s)")
            if sh_pl:
                reasons.append(f"{sh_pl} shared place(s)")
            scored.append(
                (
                    total,
                    {
                        "source_id": pid,
                        "target_id": other_id,
                        "score": total,
                        "graph_score": round(graph_score, 4),
                        "text_score": 0.0,
                        "geo_score": round(geo_score, 4),
                        "shared_events": sh_ev,
                        "shared_orgs": sh_org,
                        "shared_places": sh_pl,
                        "reasons_json": json.dumps(reasons),
                        "updated_at": now,
                    },
                )
            )
        scored.sort(key=lambda pair: pair[0], reverse=True)
        for _, row in scored[:top_k]:
            sim_rows.append(row)

    sim_spec = SNAPSHOT_TABLE_BY_NAME["entity_similarity"]
    frames["entity_similarity"] = (
        pl.DataFrame(sim_rows, schema=sim_spec.polars_schema())
        if sim_rows
        else pl.DataFrame(schema=sim_spec.polars_schema())
    )
    out_manifest = write_snapshot_tables(
        snapshots_dir,
        frames,
        version=output_version,
        fmt=fmt,
        source_pipeline="compute_similarities",
        parent_version=manifest.version,
        alembic_revision=manifest.alembic_revision,
    )
    return (
        {
            "people_processed": len(people),
            "vectors_stored": frames["entity_vector"].height,
            "similarity_pairs_stored": len(sim_rows),
            "vector_version": "disk_graph_v1",
            "vector_dim": 0,
            "duration_ms": round((time.perf_counter() - t0) * 1000.0, 2),
            "snapshot_version": out_manifest.version,
        },
        out_manifest,
    )


def run_promote_publications_on_disk(
    snapshots_dir: Path,
    *,
    input_version: str = "latest",
    output_version: str | None = None,
    fmt: DiskFormat = "parquet",
    limit: int = 5000,
) -> tuple[dict[str, Any], SnapshotManifest]:
    """Promote news `source_reference` URLs into `publication` entities + `MENTIONS` offline."""
    t0 = time.perf_counter()
    manifest, frames = read_snapshot_tables(snapshots_dir, version=input_version)
    now = datetime.now(UTC).replace(tzinfo=None)

    entities_df = frames["entity"]
    conns_df = frames["connection"]
    sources_df = frames["source_reference"]

    existing_urls: dict[str, str] = {
        str(r["url"]): str(r["id"])
        for r in entities_df.filter(
            (pl.col("type") == "publication") & pl.col("url").is_not_null()
        )
        .select("id", "url")
        .iter_rows(named=True)
    }
    ent_types = {
        str(r["id"]): str(r["type"])
        for r in entities_df.select("id", "type").iter_rows(named=True)
    }
    existing_conn_ids = set(conns_df["id"].to_list())
    existing_edge_keys: set[tuple[str, str, str]] = {
        (str(r["source_id"]), str(r["target_id"]), str(r["label"]))
        for r in conns_df.select("source_id", "target_id", "label").iter_rows(
            named=True
        )
    }

    new_pubs: list[dict[str, Any]] = []
    new_mentions: list[dict[str, Any]] = []
    reused = 0
    scanned = 0
    for r in sources_df.head(limit).iter_rows(named=True):
        scanned += 1
        url = str(r.get("url") or "").strip()
        if not url.startswith(("http://", "https://")):
            continue
        if "wikipedia.org" in url or "wikidata.org" in url:
            continue
        tid = str(r["target_id"])
        ttype = ent_types.get(tid)
        if ttype not in ("event", "person", "organization", "place"):
            continue

        pub_id = existing_urls.get(url)
        if pub_id is None:
            pub_id = entity_uuid("publication_url", url)
            existing_urls[url] = pub_id
            dom = urlparse(url).netloc.lower().removeprefix("www.") or None
            title = clean_display_text(str(r.get("title") or dom or url), max_len=180)
            new_pubs.append(
                {
                    "id": pub_id,
                    "type": "publication",
                    "external_id": f"url:{pub_id}",
                    "name": title or dom or "News Article",
                    "description": None,
                    "occurred_at": None,
                    "ended_at": None,
                    "ingested_at": now,
                    "origin": "ingested",
                    "connection_count": 1,
                    "relevance_score": 0.5,
                    "country_code": None,
                    "country_name": None,
                    "region": None,
                    "city": None,
                    "latitude": None,
                    "longitude": None,
                    "place_kind": None,
                    "url": url,
                    "publisher": dom,
                    "published_at": r.get("published_at") or r.get("fetched_at") or now,
                    "source_updated_at": r.get("source_updated_at"),
                    "media_leaning": None,
                    "media_reliability": None,
                    "media_hidden": False,
                    "is_fictional": False,
                    "is_journalist": False,
                    "is_parent_event": False,
                    "parent_event_id": None,
                    "event_size": None,
                    "event_scope": None,
                    "subevent_count": 0,
                    "i18n_json": None,
                }
            )
        else:
            reused += 1

        cid = connection_uuid(pub_id, tid, "MENTIONS", None, None)
        edge_key = (pub_id, tid, "MENTIONS")
        if cid not in existing_conn_ids and edge_key not in existing_edge_keys:
            existing_conn_ids.add(cid)
            existing_edge_keys.add(edge_key)
            new_mentions.append(
                {
                    "id": cid,
                    "source_id": pub_id,
                    "target_id": tid,
                    "source_type": "publication",
                    "target_type": ttype,
                    "effective_at": r.get("published_at") or r.get("fetched_at") or now,
                    "label": "MENTIONS",
                    "description": None,
                    "start_time": None,
                    "end_time": None,
                    "origin": "ingested",
                    "freshness": 0.5,
                    "weight": 0.5,
                    "smart_rank_score": 0.0,
                    "weight_updated_at": None,
                }
            )

    if new_pubs:
        pub_df = pl.DataFrame(
            new_pubs, schema=SNAPSHOT_TABLE_BY_NAME["entity"].polars_schema()
        )
        frames["entity"] = _upsert_frame_by_pk(entities_df, pub_df, "entity")
    if new_mentions:
        m_df = pl.DataFrame(
            new_mentions, schema=SNAPSHOT_TABLE_BY_NAME["connection"].polars_schema()
        )
        frames["connection"] = _upsert_frame_by_pk(conns_df, m_df, "connection")

    out_manifest = write_snapshot_tables(
        snapshots_dir,
        frames,
        version=output_version,
        fmt=fmt,
        source_pipeline="promote_publications",
        parent_version=manifest.version,
        alembic_revision=manifest.alembic_revision,
    )
    return (
        {
            "sources_scanned": scanned,
            "publications_created": len(new_pubs),
            "publications_reused": reused,
            "mentions_created": len(new_mentions),
            "duration_ms": round((time.perf_counter() - t0) * 1000.0, 2),
            "snapshot_version": out_manifest.version,
        },
        out_manifest,
    )


def run_enrich_descriptions_on_disk(
    snapshots_dir: Path,
    *,
    input_version: str = "latest",
    output_version: str | None = None,
    fmt: DiskFormat = "parquet",
    entity_type: str | None = None,
    limit: int = 400,
    clear_placeholders: bool = True,
) -> tuple[dict[str, Any], SnapshotManifest]:
    """Sanitize HTML entities & remove placeholder bios offline on a disk snapshot."""
    t0 = time.perf_counter()
    manifest, frames = read_snapshot_tables(snapshots_dir, version=input_version)
    entities_df = frames["entity"]

    scanned = 0
    cleaned_count = 0
    placeholders_cleared = 0
    out_rows: list[dict[str, Any]] = []
    for r in entities_df.iter_rows(named=True):
        rc = dict(r)
        if (
            (entity_type is None or str(r["type"]) == entity_type)
            and scanned < limit
            and r.get("origin") != "manual"
        ):
            scanned += 1
            desc = r.get("description")
            if isinstance(desc, str) and desc.strip():
                if clear_placeholders and _PLACEHOLDER_DESC_RE.search(desc.strip()):
                    rc["description"] = None
                    placeholders_cleared += 1
                else:
                    fixed = clean_display_text(desc)
                    if fixed != desc:
                        rc["description"] = fixed
                        cleaned_count += 1
        out_rows.append(rc)

    ent_spec = SNAPSHOT_TABLE_BY_NAME["entity"]
    frames["entity"] = (
        pl.DataFrame(out_rows, schema=ent_spec.polars_schema())
        if out_rows
        else pl.DataFrame(schema=ent_spec.polars_schema())
    )
    out_manifest = write_snapshot_tables(
        snapshots_dir,
        frames,
        version=output_version,
        fmt=fmt,
        source_pipeline="enrich_descriptions",
        parent_version=manifest.version,
        alembic_revision=manifest.alembic_revision,
    )
    return (
        {
            "candidates_scanned": scanned,
            "enriched_count": cleaned_count,
            "placeholders_cleared": placeholders_cleared,
            "sources_added": 0,
            "duration_ms": round((time.perf_counter() - t0) * 1000.0, 2),
            "snapshot_version": out_manifest.version,
        },
        out_manifest,
    )


async def run_precompute_on_disk(
    snapshots_dir: Path,
    *,
    input_version: str = "latest",
    output_version: str | None = None,
    fmt: DiskFormat = "parquet",
    lookback_hours: float = 168.0,
    min_parent_subevents: int = 3,
    max_people_storylines: int = 600,
    storyline_llm_config: StorylineLLMConfig | None = None,
    embedder: EmbeddingProvider | None = None,
) -> tuple[dict[str, Any], SnapshotManifest]:
    """Run embeddings, artificial Storyline clustering & projections 100% offline on disk."""
    t0 = time.perf_counter()
    manifest, frames = read_snapshot_tables(snapshots_dir, version=input_version)
    now = datetime.now(UTC).replace(tzinfo=None)
    cutoff = now - timedelta(hours=lookback_hours)

    entities_df = frames["entity"]
    conns_df = frames["connection"]
    vectors_df = frames["entity_vector"]

    enc = embedder or get_default_embedder()
    ev_ver = enc.event_vector_version
    llm_cfg = storyline_llm_config or StorylineLLMConfig.from_env()
    title_provider = build_storyline_llm_provider(llm_cfg)

    try:
        # 1. Embed active leaf events missing vectors
        existing_vecs: dict[str, list[float]] = {
            str(r["entity_id"]): json.loads(str(r["vector_json"]))
            for r in vectors_df.filter(pl.col("vector_version") == ev_ver)
            .select("entity_id", "vector_json")
            .iter_rows(named=True)
        }

        active_leaves: list[dict[str, Any]] = []
        for r in entities_df.filter(
            (pl.col("type") == "event") & (~pl.col("is_parent_event").fill_null(False))
        ).iter_rows(named=True):
            ts = r.get("occurred_at") or r.get("published_at") or r.get("ingested_at")
            if ts is None or ts >= cutoff:
                active_leaves.append(dict(r))

        to_embed = [e for e in active_leaves if str(e["id"]) not in existing_vecs]
        new_vec_rows: list[dict[str, Any]] = []
        if to_embed:
            texts = [
                format_embedding_text(
                    title=str(e["name"]),
                    description=e.get("description"),
                    country_code=e.get("country_code"),
                )
                for e in to_embed
            ]
            computed = enc.embed_texts(texts)
            for e, vec in zip(to_embed, computed, strict=True):
                eid = str(e["id"])
                rounded = [round(float(x), 5) for x in vec]
                existing_vecs[eid] = rounded
                new_vec_rows.append(
                    {
                        "entity_id": eid,
                        "vector_dim": len(rounded),
                        "vector_json": json.dumps(rounded),
                        "norm": 1.0,
                        "feature_count": 1,
                        "vector_version": ev_ver,
                        "updated_at": now,
                    }
                )

        # 2. Cluster active leaf events into artificial Storylines
        embedded_leaves = [e for e in active_leaves if str(e["id"]) in existing_vecs]
        mention_counts: Counter[str] = Counter()
        event_people: dict[str, list[tuple[str, str, float, float]]] = defaultdict(list)
        person_names: dict[str, str] = {
            str(r["id"]): str(r["name"])
            for r in entities_df.filter(pl.col("type") == "person")
            .select("id", "name")
            .iter_rows(named=True)
        }
        for r in conns_df.iter_rows(named=True):
            if r.get("source_type") == "publication" or r.get("label") == "MENTIONS":
                mention_counts[str(r["target_id"])] += 1
            elif r.get("label") == "ATTENDED" and str(r["source_id"]) in person_names:
                event_people[str(r["target_id"])].append(
                    (
                        str(r["source_id"]),
                        person_names[str(r["source_id"])],
                        float(r.get("weight") or 0.5),
                        float(r.get("freshness") or 0.5),
                    )
                )

        new_storylines: list[dict[str, Any]] = []
        child_to_parent: dict[str, str] = {}
        new_part_of: list[dict[str, Any]] = []
        new_attended: list[dict[str, Any]] = []
        llm_calls_used = 0

        if len(embedded_leaves) >= min_parent_subevents:
            vec_mat = np.asarray(
                [existing_vecs[str(e["id"])] for e in embedded_leaves], dtype=np.float32
            )
            clusters = cluster_active_events_to_parents(
                embedded_leaves,
                vec_mat,
                min_subevents=min_parent_subevents,
            )
            for idxs in clusters:
                members = [embedded_leaves[i] for i in idxs]
                times: list[datetime] = []
                for m in members:
                    raw_t = (
                        m.get("occurred_at")
                        or m.get("published_at")
                        or m.get("ingested_at")
                    )
                    if isinstance(raw_t, datetime):
                        times.append(raw_t)
                earliest: datetime = min(times) if times else now
                latest: datetime = max(times) if times else earliest
                countries = {
                    str(m["country_code"]).upper()
                    for m in members
                    if m.get("country_code")
                }
                cities = {str(m["city"]) for m in members if m.get("city")}
                total_mentions = sum(
                    mention_counts.get(str(m["id"]), 0) for m in members
                )
                p_size = classify_event_size(
                    subevent_count=len(members), mention_count=total_mentions
                )
                p_scope = classify_event_scope(country_codes=countries, cities=cities)
                p_stats: dict[str, dict[str, Any]] = {}
                for m in members:
                    for pid, pname, pw, pf in event_people.get(str(m["id"]), ()):
                        ent = p_stats.setdefault(
                            pid,
                            {"name": pname, "count": 0, "weight": 0.0, "fresh": 0.0},
                        )
                        ent["count"] += 1
                        ent["weight"] += pw
                        ent["fresh"] = max(ent["fresh"], pf)
                ranked_p = sorted(
                    p_stats.items(),
                    key=lambda kv: (kv[1]["count"], kv[1]["weight"]),
                    reverse=True,
                )
                top_names = [kv[1]["name"] for kv in ranked_p[:4]]
                modal_cc = next(iter(sorted(countries)), None)
                title = synthesize_storyline_title(
                    members,
                    top_person_names=top_names,
                    modal_country_code=modal_cc,
                    earliest=earliest,
                    target_language=llm_cfg.target_language,
                )
                desc = build_parent_description(
                    size=p_size,
                    scope=p_scope,
                    subevent_count=len(members),
                    country_count=len(countries),
                    top_person_names=top_names,
                    earliest=earliest,
                    target_language=llm_cfg.target_language,
                )
                if (
                    title_provider.is_llm
                    and len(members) >= llm_cfg.min_subevents_for_llm
                    and llm_calls_used < llm_cfg.max_llm_calls_per_run
                ):
                    llm_calls_used += 1
                    llm_out = await title_provider.generate(
                        StorylineNamingInput(
                            member_headlines=tuple(
                                str(m.get("name") or "") for m in members[:12]
                            ),
                            top_people=tuple(top_names[:5]),
                            country_names=tuple(sorted(countries)),
                            event_size=p_size,
                            event_scope=p_scope,
                            subevent_count=len(members),
                            earliest=earliest,
                            latest=latest,
                            target_language=llm_cfg.target_language,
                        )
                    )
                    if llm_out is not None:
                        title = llm_out.title
                        if llm_out.description:
                            desc = llm_out.description

                i18n_blob = build_storyline_i18n_json(
                    members,
                    size=p_size,
                    scope=p_scope,
                    country_count=len(countries),
                    top_person_names=top_names,
                    modal_country_code=modal_cc,
                    earliest=earliest,
                    primary_language=llm_cfg.target_language,
                    primary_title=title,
                    primary_description=desc,
                )

                sid = str(
                    uuid.uuid5(
                        uuid.NAMESPACE_URL,
                        f"caatch:storyline:{earliest.toordinal() // 5}:{_normalize_name_key(title)}",
                    )
                )
                new_storylines.append(
                    {
                        "id": sid,
                        "type": "event",
                        "external_id": None,
                        "name": title,
                        "description": desc,
                        "occurred_at": earliest,
                        "ended_at": latest,
                        "ingested_at": now,
                        "origin": "storyline",
                        "connection_count": len(members) + total_mentions,
                        "relevance_score": round(math.log1p(len(members)) * 5.0, 4),
                        "country_code": modal_cc,
                        "country_name": None,
                        "region": None,
                        "city": None,
                        "latitude": None,
                        "longitude": None,
                        "place_kind": None,
                        "url": None,
                        "publisher": None,
                        "published_at": None,
                        "source_updated_at": None,
                        "media_leaning": None,
                        "media_reliability": None,
                        "media_hidden": False,
                        "is_fictional": False,
                        "is_journalist": False,
                        "is_parent_event": True,
                        "parent_event_id": None,
                        "event_size": p_size,
                        "event_scope": p_scope,
                        "subevent_count": len(members),
                        "i18n_json": i18n_blob,
                    }
                )
                for m in members:
                    mid = str(m["id"])
                    child_to_parent[mid] = sid
                    new_part_of.append(
                        {
                            "id": connection_uuid(mid, sid, "PART_OF", None, None),
                            "source_id": mid,
                            "target_id": sid,
                            "source_type": "event",
                            "target_type": "event",
                            "effective_at": m.get("occurred_at") or earliest,
                            "label": "PART_OF",
                            "description": "Grouped into storyline",
                            "start_time": None,
                            "end_time": None,
                            "origin": "storyline",
                            "freshness": 1.0,
                            "weight": 1.0,
                            "smart_rank_score": 0.0,
                            "weight_updated_at": now,
                        }
                    )
                for pid, info in ranked_p[:8]:
                    wt = round(
                        min(
                            25.0,
                            max(
                                0.5,
                                info["weight"] * 0.65 + math.log1p(info["count"]) * 1.5,
                            ),
                        ),
                        4,
                    )
                    fr = round(max(0.25, min(1.0, info["fresh"])), 4)
                    new_attended.append(
                        {
                            "id": connection_uuid(pid, sid, "ATTENDED", None, None),
                            "source_id": pid,
                            "target_id": sid,
                            "source_type": "person",
                            "target_type": "event",
                            "effective_at": latest,
                            "label": "ATTENDED",
                            "description": f"Involved in {info['count']} developments",
                            "start_time": None,
                            "end_time": None,
                            "origin": "storyline",
                            "freshness": fr,
                            "weight": wt,
                            "smart_rank_score": round(wt * (0.65 + 0.35 * fr), 4),
                            "weight_updated_at": now,
                        }
                    )

        # Tier B per-person lexical Storylines on disk
        if max_people_storylines > 0:
            ev_by_id = {str(e["id"]): e for e in active_leaves}
            per_person_ungrouped: dict[str, list[dict[str, Any]]] = defaultdict(list)
            for r in conns_df.filter(pl.col("label") == "ATTENDED").iter_rows(
                named=True
            ):
                pid = str(r["source_id"])
                eid = str(r["target_id"])
                if (
                    eid in ev_by_id
                    and eid not in child_to_parent
                    and pid in person_names
                ):
                    per_person_ungrouped[pid].append(ev_by_id[eid])

            for pid in list(per_person_ungrouped.keys())[:max_people_storylines]:
                evs = [
                    e
                    for e in per_person_ungrouped[pid]
                    if str(e["id"]) not in child_to_parent
                ]
                if not evs:
                    continue
                pname = person_names[pid]
                for grp in cluster_person_leaf_events_multilingual(
                    evs,
                    {
                        str(e["id"]): np.asarray(
                            existing_vecs[str(e["id"])], dtype=np.float32
                        )
                        for e in evs
                        if str(e["id"]) in existing_vecs
                    },
                )[:8]:
                    members = [
                        evs[i] for i in grp if str(evs[i]["id"]) not in child_to_parent
                    ]
                    if not members:
                        continue
                    raw_ev_t = members[0].get("occurred_at")
                    earliest_b: datetime = (
                        raw_ev_t if isinstance(raw_ev_t, datetime) else now
                    )
                    title = synthesize_storyline_title(
                        members,
                        top_person_names=[pname],
                        earliest=earliest_b,
                        target_language=llm_cfg.target_language,
                    )
                    tier_b_size = classify_event_size(subevent_count=len(members))
                    single_desc_b = (
                        str(members[0].get("description") or "")
                        if len(members) == 1
                        else None
                    )
                    desc = build_parent_description(
                        size=tier_b_size,
                        scope="national",
                        subevent_count=len(members),
                        country_count=1,
                        top_person_names=[pname],
                        single_event_description=single_desc_b,
                        earliest=earliest_b,
                        target_language=llm_cfg.target_language,
                    )
                    i18n_b = build_storyline_i18n_json(
                        members,
                        size=tier_b_size,
                        scope="national",
                        country_count=1,
                        top_person_names=[pname],
                        modal_country_code=members[0].get("country_code"),
                        modal_country_name=members[0].get("country_name"),
                        single_event_description=single_desc_b,
                        earliest=earliest_b,
                        primary_language=llm_cfg.target_language,
                        primary_title=title,
                        primary_description=desc,
                    )
                    sid = str(
                        uuid.uuid5(
                            uuid.NAMESPACE_URL,
                            f"caatch:storyline:{earliest_b.toordinal() // 5}:{_normalize_name_key(title)}:p:{pid[:8]}",
                        )
                    )
                    new_storylines.append(
                        {
                            "id": sid,
                            "type": "event",
                            "external_id": None,
                            "name": title,
                            "description": desc,
                            "occurred_at": earliest_b,
                            "ended_at": earliest_b,
                            "ingested_at": now,
                            "origin": "storyline",
                            "connection_count": len(members),
                            "relevance_score": round(math.log1p(len(members)) * 3.0, 4),
                            "country_code": members[0].get("country_code"),
                            "country_name": members[0].get("country_name"),
                            "region": None,
                            "city": None,
                            "latitude": None,
                            "longitude": None,
                            "place_kind": None,
                            "url": None,
                            "publisher": None,
                            "published_at": None,
                            "source_updated_at": None,
                            "media_leaning": None,
                            "media_reliability": None,
                            "media_hidden": False,
                            "is_fictional": False,
                            "is_journalist": False,
                            "is_parent_event": True,
                            "parent_event_id": None,
                            "event_size": tier_b_size,
                            "event_scope": "national",
                            "subevent_count": len(members),
                            "i18n_json": i18n_b,
                        }
                    )
                    for m in members:
                        mid = str(m["id"])
                        child_to_parent[mid] = sid
                        new_part_of.append(
                            {
                                "id": connection_uuid(mid, sid, "PART_OF", None, None),
                                "source_id": mid,
                                "target_id": sid,
                                "source_type": "event",
                                "target_type": "event",
                                "effective_at": m.get("occurred_at") or earliest_b,
                                "label": "PART_OF",
                                "description": "Grouped into storyline",
                                "start_time": None,
                                "end_time": None,
                                "origin": "storyline",
                                "freshness": 1.0,
                                "weight": 1.0,
                                "smart_rank_score": 0.0,
                                "weight_updated_at": now,
                            }
                        )
                    new_attended.append(
                        {
                            "id": connection_uuid(pid, sid, "ATTENDED", None, None),
                            "source_id": pid,
                            "target_id": sid,
                            "source_type": "person",
                            "target_type": "event",
                            "effective_at": earliest_b,
                            "label": "ATTENDED",
                            "description": "Involved in storyline",
                            "start_time": None,
                            "end_time": None,
                            "origin": "storyline",
                            "freshness": 0.6,
                            "weight": 1.5,
                            "smart_rank_score": 1.3,
                            "weight_updated_at": now,
                        }
                    )

        # Update child entities with parent_event_id + merge new Storylines/vectors/connections
        updated_ent_rows: list[dict[str, Any]] = []
        for r in entities_df.iter_rows(named=True):
            rc = dict(r)
            eid = str(r["id"])
            if eid in child_to_parent:
                rc["parent_event_id"] = child_to_parent[eid]
            if (
                r["type"] == "event"
                and not r.get("is_parent_event")
                and not r.get("event_size")
            ):
                rc["event_size"] = classify_event_size(
                    mention_count=mention_counts.get(eid, 0)
                )
                rc["event_scope"] = classify_event_scope(
                    country_codes={r["country_code"]}
                    if r.get("country_code")
                    else set(),
                    cities={r["city"]} if r.get("city") else set(),
                )
            updated_ent_rows.append(rc)

        ent_spec = SNAPSHOT_TABLE_BY_NAME["entity"]
        base_ents = (
            pl.DataFrame(updated_ent_rows, schema=ent_spec.polars_schema())
            if updated_ent_rows
            else pl.DataFrame(schema=ent_spec.polars_schema())
        )
        if new_storylines:
            story_df = pl.DataFrame(new_storylines, schema=ent_spec.polars_schema())
            frames["entity"] = _upsert_frame_by_pk(base_ents, story_df, "entity")
        else:
            frames["entity"] = base_ents

        if new_vec_rows:
            v_spec = SNAPSHOT_TABLE_BY_NAME["entity_vector"]
            frames["entity_vector"] = _upsert_frame_by_pk(
                vectors_df,
                pl.DataFrame(new_vec_rows, schema=v_spec.polars_schema()),
                "entity_vector",
            )

        delta_conns = new_part_of + new_attended
        if delta_conns:
            c_spec = SNAPSHOT_TABLE_BY_NAME["connection"]
            frames["connection"] = _upsert_frame_by_pk(
                conns_df,
                pl.DataFrame(delta_conns, schema=c_spec.polars_schema()),
                "connection",
            )

        out_manifest = write_snapshot_tables(
            snapshots_dir,
            frames,
            version=output_version,
            fmt=fmt,
            source_pipeline="precompute",
            parent_version=manifest.version,
            alembic_revision=manifest.alembic_revision,
        )
        stats = {
            "queue_items_drained": 0,
            "media_ratings_applied": 0,
            "publications_embedded": 0,
            "events_embedded": len(new_vec_rows),
            "event_links_created": len(new_part_of),
            "events_classified": len(active_leaves),
            "parent_events_upserted": len(new_storylines),
            "subevents_grouped": len(child_to_parent),
            "event_projections_written": 0,
            "person_projections_written": 0,
            "smart_ranks_updated": len(new_attended),
            "duration_ms": round((time.perf_counter() - t0) * 1000.0, 2),
            "snapshot_version": out_manifest.version,
        }
        return stats, out_manifest
    finally:
        await title_provider.aclose()


def run_quality_check_on_disk(
    snapshots_dir: Path,
    *,
    input_version: str = "latest",
) -> dict[str, Any]:
    """Run read-only graph data quality checks directly on a versioned disk snapshot."""
    t0 = time.perf_counter()
    manifest, frames = read_snapshot_tables(
        snapshots_dir, version=input_version, verify_checksums=True
    )
    ents = frames["entity"]
    conns = frames["connection"]
    srcs = frames["source_reference"]

    ent_ids = set(ents["id"].to_list())
    total_edges = conns.height
    self_loops = conns.filter(pl.col("source_id") == pl.col("target_id")).height
    dangling = (
        conns.filter(
            (~pl.col("source_id").is_in(list(ent_ids)))
            | (~pl.col("target_id").is_in(list(ent_ids)))
        ).height
        if total_edges > 0
        else 0
    )

    non_story_ents = ents.filter(~pl.col("is_parent_event").fill_null(False))
    src_targets = set(srcs["target_id"].to_list())
    with_prov = (
        non_story_ents.filter(pl.col("id").is_in(list(src_targets))).height
        if non_story_ents.height > 0
        else 0
    )
    prov_pct = (
        (with_prov / non_story_ents.height) * 100.0
        if non_story_ents.height > 0
        else 100.0
    )

    placeholder_cnt = (
        ents.filter(
            pl.col("description")
            .fill_null("")
            .str.contains(r"(?i)^public figure mentioned in")
        ).height
        if ents.height > 0
        else 0
    )

    checks: list[dict[str, Any]] = [
        {
            "name": "snapshot_integrity",
            "status": "pass",
            "score": 100.0,
            "summary": f"SHA-256 verified for {len(manifest.tables)} tables ({manifest.total_rows} rows) in {manifest.version}",
        },
        {
            "name": "domain_schema_compliance",
            "status": "pass" if (self_loops == 0 and dangling == 0) else "fail",
            "score": 100.0 if (self_loops == 0 and dangling == 0) else 50.0,
            "summary": f"{total_edges} edges checked; {self_loops} self-loops, {dangling} dangling endpoints",
        },
        {
            "name": "provenance_coverage",
            "status": "pass" if prov_pct >= 60.0 else "warn",
            "score": round(min(100.0, prov_pct), 1),
            "summary": f"{with_prov}/{non_story_ents.height} non-storyline entities backed by sources ({prov_pct:.1f}%)",
        },
        {
            "name": "placeholder_hygiene",
            "status": "pass" if placeholder_cnt == 0 else "warn",
            "score": 100.0 if placeholder_cnt == 0 else 75.0,
            "summary": f"{placeholder_cnt} unresolved placeholder descriptions",
        },
    ]
    passed = sum(1 for c in checks if c["status"] == "pass")
    warned = sum(1 for c in checks if c["status"] == "warn")
    failed = sum(1 for c in checks if c["status"] == "fail")
    avg_score = round(sum(float(c["score"]) for c in checks) / len(checks), 2)
    overall = "fail" if failed > 0 else ("warn" if warned > 0 else "pass")
    return {
        "overall_status": overall,
        "overall_score": avg_score,
        "passed_checks": passed,
        "warned_checks": warned,
        "failed_checks": failed,
        "snapshot_version": manifest.version,
        "duration_ms": round((time.perf_counter() - t0) * 1000.0, 2),
        "checks": checks,
    }
