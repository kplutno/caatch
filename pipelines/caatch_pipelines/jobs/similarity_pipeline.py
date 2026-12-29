"""Hybrid People Vector & Similarity Calculation Pipeline.

Constructs a 3-channel hybrid profile for every `Person`:
1. Graph / Behavioral Channel (55%): IDF-weighted sparse vector over attached
   Events, Organizations, and Places weighted by persisted `connection.weight`.
2. Semantic Text Channel (30%): Sublinear TF-IDF unigrams + bigrams over the
   person's description and titles of their top attached organizations/events.
3. Geographic & Era Channel (15%): Country, region, birth decade, active era.

Projects each person's hybrid profile into a deterministic 128-dim L2-normalized
dense vector (`entity_vector`) via signed feature hashing (ready for pgvector or
neural embedding blending later), AND computes exact inverted-index Top-K similar
people with decomposable scores & human-readable reasons (`entity_similarity`).
"""

import hashlib
import heapq
import json
import math
import re
import time
import unicodedata
import uuid
from collections import Counter, defaultdict
from dataclasses import dataclass
from datetime import UTC, datetime

from sqlalchemy import delete, text
from sqlmodel import col, select
from sqlmodel.ext.asyncio.session import AsyncSession

from caatch_pipelines.db_models import (
    Connection,
    Entity,
    EntitySimilarity,
    EntityType,
    EntityVector,
    SimilarPersonRead,
)

VECTOR_DIM = 128
VECTOR_VERSION = "hybrid_v1"

CHANNEL_WEIGHTS: dict[str, float] = {
    "graph": 0.55,
    "text": 0.30,
    "geo": 0.15,
}

_TOKEN_RE = re.compile(r"[a-z]{3,}")
_STOPWORDS: frozenset[str] = frozenset(
    {
        "the",
        "and",
        "for",
        "with",
        "from",
        "that",
        "this",
        "was",
        "were",
        "are",
        "has",
        "have",
        "had",
        "been",
        "who",
        "his",
        "her",
        "their",
        "its",
        "also",
        "into",
        "over",
        "under",
        "after",
        "before",
        "between",
        "during",
        "since",
        "until",
        "about",
        "born",
        "died",
        "serving",
        "served",
        "former",
        "current",
        "public",
        "figure",
        "mentioned",
        "recent",
        "news",
        "coverage",
    }
)


@dataclass(frozen=True)
class SimilarityPipelineStats:
    people_processed: int
    vectors_stored: int
    similarity_pairs_stored: int
    vector_dim: int
    vector_version: str
    top_k: int
    duration_ms: float


def _extract_tokens(text_val: str | None) -> list[str]:
    if not text_val:
        return []
    nfkd = unicodedata.normalize("NFKD", text_val)
    ascii_str = "".join(ch for ch in nfkd if not unicodedata.combining(ch)).lower()
    raw = [t for t in _TOKEN_RE.findall(ascii_str) if t not in _STOPWORDS]
    # Include unigrams + informative adjacent bigrams (e.g., "prime_minister")
    out = list(raw)
    out.extend(f"{raw[i]}_{raw[i + 1]}" for i in range(len(raw) - 1))
    return out


def _l2_normalize(weights: dict[str, float]) -> dict[str, float]:
    norm_sq = sum(v * v for v in weights.values())
    if norm_sq <= 0.0:
        return {}
    inv = 1.0 / math.sqrt(norm_sq)
    return {k: v * inv for k, v in weights.items()}


def project_to_dense_vector(
    channel_features: dict[str, dict[str, float]], dim: int = VECTOR_DIM
) -> tuple[list[float], float]:
    """Deterministically project multi-channel sparse features to an L2-normalized dense vector."""
    vec = [0.0] * dim
    for channel, feats in channel_features.items():
        ch_scale = math.sqrt(CHANNEL_WEIGHTS.get(channel, 0.1))
        for feat_key, val in feats.items():
            digest = hashlib.blake2b(
                f"{channel}:{feat_key}".encode(), digest_size=8
            ).digest()
            raw_int = int.from_bytes(digest, "little")
            bucket = raw_int % dim
            sign = 1.0 if ((raw_int >> 16) & 1) == 0 else -1.0
            vec[bucket] += sign * ch_scale * val

    norm = math.sqrt(sum(x * x for x in vec))
    if norm > 0.0:
        vec = [round(x / norm, 5) for x in vec]
    return vec, round(norm, 5)


async def run_people_similarity_pipeline(
    session: AsyncSession,
    *,
    top_k: int = 15,
    min_score: float = 0.10,
    vector_dim: int = VECTOR_DIM,
    batch_size: int = 2000,
    now: datetime | None = None,
) -> SimilarityPipelineStats:
    """Compute hybrid 128-dim people vectors and exact inverted-index Top-K similarities."""
    t0 = time.perf_counter()
    ref_now = (now or datetime.now(UTC)).replace(tzinfo=None)

    people = list(
        (
            await session.exec(
                select(Entity).where(col(Entity.type) == EntityType.person)
            )
        ).all()
    )
    n_people = len(people)
    if n_people == 0:
        return SimilarityPipelineStats(
            people_processed=0,
            vectors_stored=0,
            similarity_pairs_stored=0,
            vector_dim=vector_dim,
            vector_version=VECTOR_VERSION,
            top_k=top_k,
            duration_ms=0.0,
        )

    person_ids = [p.id for p in people]
    person_id_set = set(person_ids)

    # Load person connections in chunked single-column index lookups (avoids CockroachDB
    # OR full-table scans and asyncpg's 32,767 parameter limit).
    conns_by_id: dict[uuid.UUID, Connection] = {}
    for offset in range(0, len(person_ids), batch_size):
        chunk_pids = person_ids[offset : offset + batch_size]
        out_rows = (
            await session.exec(
                select(Connection).where(col(Connection.source_id).in_(chunk_pids))
            )
        ).all()
        in_rows = (
            await session.exec(
                select(Connection).where(col(Connection.target_id).in_(chunk_pids))
            )
        ).all()
        for c in out_rows:
            conns_by_id[c.id] = c
        for c in in_rows:
            conns_by_id[c.id] = c
    conns = list(conns_by_id.values())
    counterpart_ids = list(
        {c.target_id if c.source_id in person_id_set else c.source_id for c in conns}
        - person_id_set
    )
    counterparts: dict[uuid.UUID, Entity] = {}
    for offset in range(0, len(counterpart_ids), batch_size):
        chunk_ids = counterpart_ids[offset : offset + batch_size]
        rows = (
            await session.exec(select(Entity).where(col(Entity.id).in_(chunk_ids)))
        ).all()
        for ent in rows:
            counterparts[ent.id] = ent

    # End the read transaction before CPU-heavy TF-IDF / cosine computation so zero
    # database read locks or open transaction timestamps are held during compute.
    await session.commit()

    # Build per-person raw channel signals
    raw_graph: dict[uuid.UUID, dict[uuid.UUID, float]] = defaultdict(dict)
    raw_text_counts: dict[uuid.UUID, Counter[str]] = {}
    raw_geo: dict[uuid.UUID, dict[str, float]] = {}

    for conn in conns:
        if conn.source_id in person_id_set and conn.target_id in counterparts:
            pid, cp_id = conn.source_id, conn.target_id
        elif conn.target_id in person_id_set and conn.source_id in counterparts:
            pid, cp_id = conn.target_id, conn.source_id
        else:
            continue
        link_w = conn.weight if conn.weight > 0 else 0.5
        prev = raw_graph[pid].get(cp_id, 0.0)
        if link_w > prev:
            raw_graph[pid][cp_id] = link_w

    for p in people:
        tok_counter = Counter(_extract_tokens(p.description))
        # Enrich text profile with titles of person's top connected orgs/events
        attached = sorted(
            raw_graph.get(p.id, {}).items(), key=lambda kv: kv[1], reverse=True
        )[:12]
        for cp_id, _ in attached:
            cp = counterparts.get(cp_id)
            if cp and cp.type in {EntityType.event, EntityType.organization}:
                for tok in _extract_tokens(cp.name):
                    tok_counter[tok] += 1
        raw_text_counts[p.id] = tok_counter

        geo_feats: dict[str, float] = {}
        if p.country_code:
            geo_feats[f"cc:{p.country_code.upper()}"] = 1.0
        if p.region:
            geo_feats[f"reg:{p.region.lower()}"] = 0.7
        if p.occurred_at is not None:
            decade = (p.occurred_at.year // 10) * 10
            geo_feats[f"born:{decade}s"] = 0.6
        raw_geo[p.id] = geo_feats

    # Compute document frequencies (IDF) for graph counterparts and text tokens
    graph_df: Counter[uuid.UUID] = Counter()
    for cp_map in raw_graph.values():
        for cp_id in cp_map:
            graph_df[cp_id] += 1

    text_df: Counter[str] = Counter()
    for tc in raw_text_counts.values():
        for tok in tc:
            text_df[tok] += 1

    geo_df: Counter[str] = Counter()
    for gf in raw_geo.values():
        for gkey in gf:
            geo_df[gkey] += 1

    # Normalize per-channel sparse vectors and build dense 128-dim projections
    norm_graph: dict[uuid.UUID, dict[str, float]] = {}
    norm_text: dict[uuid.UUID, dict[str, float]] = {}
    norm_geo: dict[uuid.UUID, dict[str, float]] = {}

    # Inverted index: (channel, feature_key) -> list[(person_id, norm_val)]
    inverted: dict[tuple[str, str], list[tuple[uuid.UUID, float]]] = defaultdict(list)
    max_df_graph = max(250, int(0.30 * n_people))
    max_df_text = max(200, int(0.20 * n_people))
    max_df_geo = max(400, int(0.45 * n_people))

    vector_rows: list[tuple[uuid.UUID, int, str, float, int, str, datetime]] = []

    for p in people:
        g_weighted = {
            str(cp_id): w * (math.log((1.0 + n_people) / (1.0 + graph_df[cp_id])) + 1.0)
            for cp_id, w in raw_graph.get(p.id, {}).items()
        }
        g_unit = _l2_normalize(g_weighted)
        norm_graph[p.id] = g_unit

        t_weighted = {
            tok: (1.0 + math.log(cnt))
            * (math.log((1.0 + n_people) / (1.0 + text_df[tok])) + 1.0)
            for tok, cnt in raw_text_counts[p.id].items()
            if text_df[tok] >= 2 and text_df[tok] <= max_df_text
        }
        # Keep top 40 highest-TF-IDF tokens per person for clean semantic focus
        if len(t_weighted) > 40:
            t_weighted = dict(
                heapq.nlargest(40, t_weighted.items(), key=lambda kv: kv[1])
            )
        t_unit = _l2_normalize(t_weighted)
        norm_text[p.id] = t_unit

        geo_weighted = {
            gkey: w * (math.log((1.0 + n_people) / (1.0 + geo_df[gkey])) + 1.0)
            for gkey, w in raw_geo[p.id].items()
            if geo_df[gkey] >= 2
        }
        geo_unit = _l2_normalize(geo_weighted)
        norm_geo[p.id] = geo_unit

        dense_vec, raw_norm = project_to_dense_vector(
            {"graph": g_unit, "text": t_unit, "geo": geo_unit}, dim=vector_dim
        )
        feat_count = len(g_unit) + len(t_unit) + len(geo_unit)
        vector_rows.append(
            (
                p.id,
                vector_dim,
                json.dumps(dense_vec),
                raw_norm,
                feat_count,
                VECTOR_VERSION,
                ref_now,
            )
        )

        for fkey, fval in g_unit.items():
            if graph_df[uuid.UUID(fkey)] <= max_df_graph:
                inverted[("graph", fkey)].append((p.id, fval))
        for fkey, fval in t_unit.items():
            inverted[("text", fkey)].append((p.id, fval))
        for fkey, fval in geo_unit.items():
            if geo_df[fkey] <= max_df_geo:
                inverted[("geo", fkey)].append((p.id, fval))

    # Accumulate exact per-channel cosine dot products via inverted index
    pair_graph: dict[tuple[uuid.UUID, uuid.UUID], float] = defaultdict(float)
    pair_text: dict[tuple[uuid.UUID, uuid.UUID], float] = defaultdict(float)
    pair_geo: dict[tuple[uuid.UUID, uuid.UUID], float] = defaultdict(float)

    for (channel, _fkey), postings in inverted.items():
        if len(postings) < 2:
            continue
        target_dict = (
            pair_graph
            if channel == "graph"
            else (pair_text if channel == "text" else pair_geo)
        )
        for i in range(len(postings)):
            id_a, w_a = postings[i]
            for j in range(i + 1, len(postings)):
                id_b, w_b = postings[j]
                pair = (id_a, id_b) if id_a < id_b else (id_b, id_a)
                target_dict[pair] += w_a * w_b

    # Score candidate pairs and maintain Top-K heap per person
    all_pairs = set(pair_graph.keys()) | set(pair_text.keys()) | set(pair_geo.keys())
    heaps: dict[uuid.UUID, list[tuple[float, uuid.UUID, float, float, float]]] = (
        defaultdict(list)
    )

    for id_a, id_b in all_pairs:
        gs = min(1.0, pair_graph.get((id_a, id_b), 0.0))
        ts = min(1.0, pair_text.get((id_a, id_b), 0.0))
        geos = min(1.0, pair_geo.get((id_a, id_b), 0.0))

        # Renormalize channel weights over channels actually present on both people
        w_sum = 0.0
        total = 0.0
        if norm_graph[id_a] and norm_graph[id_b]:
            total += CHANNEL_WEIGHTS["graph"] * gs
            w_sum += CHANNEL_WEIGHTS["graph"]
        if norm_text[id_a] and norm_text[id_b]:
            total += CHANNEL_WEIGHTS["text"] * ts
            w_sum += CHANNEL_WEIGHTS["text"]
        if norm_geo[id_a] and norm_geo[id_b]:
            total += CHANNEL_WEIGHTS["geo"] * geos
            w_sum += CHANNEL_WEIGHTS["geo"]

        if w_sum <= 0.0:
            continue
        score = round(total / w_sum, 4)
        if score < min_score:
            continue

        for src_id, dst_id in ((id_a, id_b), (id_b, id_a)):
            h = heaps[src_id]
            entry = (score, dst_id, round(gs, 4), round(ts, 4), round(geos, 4))
            if len(h) < top_k:
                heapq.heappush(h, entry)
            elif score > h[0][0]:
                heapq.heapreplace(h, entry)

    # Build final Top-K rows with explainable shared entity reasons
    sim_rows: list[
        tuple[
            uuid.UUID,
            uuid.UUID,
            float,
            float,
            float,
            float,
            int,
            int,
            int,
            str,
            datetime,
        ]
    ] = []

    for src_id, h in heaps.items():
        src_cps = raw_graph.get(src_id, {})
        for score, dst_id, gs, ts, geos in sorted(h, key=lambda x: x[0], reverse=True):
            dst_cps = raw_graph.get(dst_id, {})
            shared_ids = set(src_cps.keys()) & set(dst_cps.keys())
            shared_events = 0
            shared_orgs = 0
            shared_places = 0
            ranked_shared: list[tuple[float, str]] = []
            for cp_id in shared_ids:
                cp = counterparts.get(cp_id)
                if not cp:
                    continue
                if cp.type == EntityType.event:
                    shared_events += 1
                elif cp.type == EntityType.organization:
                    shared_orgs += 1
                elif cp.type == EntityType.place:
                    shared_places += 1
                idf = math.log((1.0 + n_people) / (1.0 + graph_df[cp_id])) + 1.0
                ranked_shared.append((idf, cp.name))

            ranked_shared.sort(reverse=True)
            reasons = [name for _, name in ranked_shared[:4]]
            if not reasons and ts >= 0.15:
                reasons = ["Similar biography & political profile"]
            sim_rows.append(
                (
                    src_id,
                    dst_id,
                    score,
                    gs,
                    ts,
                    geos,
                    shared_events,
                    shared_orgs,
                    shared_places,
                    json.dumps(reasons, ensure_ascii=False),
                    ref_now,
                )
            )

    # Persist vectors & similarities via committed UNNEST bulk upserts on CockroachDB/Postgres
    # so live readers never see an empty table and write locks stay short.
    dialect_name = session.get_bind().dialect.name
    write_chunk = min(batch_size, 500)

    if dialect_name in {"cockroachdb", "postgresql"}:
        for offset in range(0, len(vector_rows), write_chunk):
            chunk = vector_rows[offset : offset + write_chunk]
            await session.execute(
                text(
                    """
                    INSERT INTO entity_vector (
                        entity_id, vector_dim, vector_json, norm,
                        feature_count, vector_version, updated_at
                    )
                    SELECT
                        u.entity_id, u.vector_dim, u.vector_json, u.norm,
                        u.feature_count, u.vector_version, u.updated_at
                    FROM unnest(
                        CAST(:ids AS uuid[]),
                        CAST(:dims AS int4[]),
                        CAST(:vecs AS text[]),
                        CAST(:norms AS float8[]),
                        CAST(:fcounts AS int4[]),
                        CAST(:versions AS text[]),
                        CAST(:updateds AS timestamp[])
                    ) AS u(entity_id, vector_dim, vector_json, norm, feature_count, vector_version, updated_at)
                    ON CONFLICT (entity_id) DO UPDATE SET
                        vector_dim = EXCLUDED.vector_dim,
                        vector_json = EXCLUDED.vector_json,
                        norm = EXCLUDED.norm,
                        feature_count = EXCLUDED.feature_count,
                        vector_version = EXCLUDED.vector_version,
                        updated_at = EXCLUDED.updated_at
                    """
                ),
                {
                    "ids": [str(r[0]) for r in chunk],
                    "dims": [r[1] for r in chunk],
                    "vecs": [r[2] for r in chunk],
                    "norms": [r[3] for r in chunk],
                    "fcounts": [r[4] for r in chunk],
                    "versions": [r[5] for r in chunk],
                    "updateds": [r[6] for r in chunk],
                },
            )
            await session.commit()

        for offset in range(0, len(sim_rows), write_chunk):
            chunk_s = sim_rows[offset : offset + write_chunk]
            await session.execute(
                text(
                    """
                    INSERT INTO entity_similarity (
                        source_id, target_id, score, graph_score, text_score, geo_score,
                        shared_events, shared_orgs, shared_places, reasons_json, updated_at
                    )
                    SELECT
                        u.source_id, u.target_id, u.score, u.graph_score, u.text_score, u.geo_score,
                        u.shared_events, u.shared_orgs, u.shared_places, u.reasons_json, u.updated_at
                    FROM unnest(
                        CAST(:srcs AS uuid[]),
                        CAST(:dsts AS uuid[]),
                        CAST(:scores AS float8[]),
                        CAST(:gscores AS float8[]),
                        CAST(:tscores AS float8[]),
                        CAST(:geoscores AS float8[]),
                        CAST(:sevs AS int4[]),
                        CAST(:sorgs AS int4[]),
                        CAST(:splaces AS int4[]),
                        CAST(:reasons AS text[]),
                        CAST(:updateds AS timestamp[])
                    ) AS u(
                        source_id, target_id, score, graph_score, text_score, geo_score,
                        shared_events, shared_orgs, shared_places, reasons_json, updated_at
                    )
                    ON CONFLICT (source_id, target_id) DO UPDATE SET
                        score = EXCLUDED.score,
                        graph_score = EXCLUDED.graph_score,
                        text_score = EXCLUDED.text_score,
                        geo_score = EXCLUDED.geo_score,
                        shared_events = EXCLUDED.shared_events,
                        shared_orgs = EXCLUDED.shared_orgs,
                        shared_places = EXCLUDED.shared_places,
                        reasons_json = EXCLUDED.reasons_json,
                        updated_at = EXCLUDED.updated_at
                    """
                ),
                {
                    "srcs": [str(r[0]) for r in chunk_s],
                    "dsts": [str(r[1]) for r in chunk_s],
                    "scores": [r[2] for r in chunk_s],
                    "gscores": [r[3] for r in chunk_s],
                    "tscores": [r[4] for r in chunk_s],
                    "geoscores": [r[5] for r in chunk_s],
                    "sevs": [r[6] for r in chunk_s],
                    "sorgs": [r[7] for r in chunk_s],
                    "splaces": [r[8] for r in chunk_s],
                    "reasons": [r[9] for r in chunk_s],
                    "updateds": [r[10] for r in chunk_s],
                },
            )
            await session.commit()

        # Trim stale pairs left over from previous runs without blanking the table first
        await session.exec(
            delete(EntitySimilarity).where(col(EntitySimilarity.updated_at) < ref_now)
        )
        await session.commit()
    else:
        await session.exec(delete(EntitySimilarity))
        await session.exec(delete(EntityVector))
        for r in vector_rows:
            session.add(
                EntityVector(
                    entity_id=r[0],
                    vector_dim=r[1],
                    vector_json=r[2],
                    norm=r[3],
                    feature_count=r[4],
                    vector_version=r[5],
                    updated_at=r[6],
                )
            )
        for rs in sim_rows:
            session.add(
                EntitySimilarity(
                    source_id=rs[0],
                    target_id=rs[1],
                    score=rs[2],
                    graph_score=rs[3],
                    text_score=rs[4],
                    geo_score=rs[5],
                    shared_events=rs[6],
                    shared_orgs=rs[7],
                    shared_places=rs[8],
                    reasons_json=rs[9],
                    updated_at=rs[10],
                )
            )
        await session.commit()
    duration_ms = round((time.perf_counter() - t0) * 1000.0, 2)
    return SimilarityPipelineStats(
        people_processed=n_people,
        vectors_stored=len(vector_rows),
        similarity_pairs_stored=len(sim_rows),
        vector_dim=vector_dim,
        vector_version=VECTOR_VERSION,
        top_k=top_k,
        duration_ms=duration_ms,
    )


async def get_similar_people(
    session: AsyncSession,
    person_id: uuid.UUID,
    *,
    limit: int = 10,
) -> list[SimilarPersonRead]:
    """Fetch precomputed Top-K similar people via indexed lookup."""
    stmt = (
        select(EntitySimilarity, Entity)
        .join(Entity, col(Entity.id) == col(EntitySimilarity.target_id))
        .where(col(EntitySimilarity.source_id) == person_id)
        .order_by(col(EntitySimilarity.score).desc(), col(Entity.name).asc())
        .limit(limit)
    )
    rows = (await session.exec(stmt)).all()
    results: list[SimilarPersonRead] = []
    for sim, ent in rows:
        reasons: list[str] = []
        if sim.reasons_json:
            try:
                parsed = json.loads(sim.reasons_json)
                if isinstance(parsed, list):
                    reasons = [str(x) for x in parsed]
            except ValueError:
                reasons = []
        results.append(
            SimilarPersonRead(
                id=ent.id,
                name=ent.name,
                description=ent.description,
                score=sim.score,
                graph_score=sim.graph_score,
                text_score=sim.text_score,
                geo_score=sim.geo_score,
                shared_events=sim.shared_events,
                shared_orgs=sim.shared_orgs,
                shared_places=sim.shared_places,
                reasons=reasons,
            )
        )
    return results
