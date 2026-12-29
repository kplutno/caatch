"""Event-Driven Lightweight Publication Embedding & Event-Grouping Pipeline.

Groups related `Publication` entities using compact 128-dim L2-normalized hybrid
embeddings (`pub_embed_v1`) and links them to matching `Event` entities via
`Publication —MENTIONS→ Event` edges — without expensive GPU models or O(N^2)
historical rescans.

Key scalability & event-driven properties:
1. Lightweight 3-channel hybrid embedding (<0.2 ms / publication):
   - Lexical semantic channel (50%): folded word unigrams + bigrams + 4-char subword
     n-grams (handles Polish/German/French/Spanish inflections naturally).
   - Entity neighborhood channel (35%): linked Person/Organization/Place UUIDs so
     cross-lingual coverage (e.g. Polish TVN24 + German Tagesschau about the same
     leaders) aligns even with zero shared words.
   - Geo & temporal bucket channel (15%): country code + overlapping 3-day buckets.
2. Active-window freezing (`lookback_hours`, default 72h):
   - Old events outside the active window are never re-embedded or re-scanned.
   - Persisted `entity_vector` rows (`vector_version = 'pub_embed_v1'`) act as an
     incremental checkpoint so repeated runs process ONLY newly arrived publications.
3. Event-driven single-publication fast path:
   - `cluster_publications_into_events(session, publication_ids=[pub_id])` processes
     a single newly created publication against only ±72h active candidate events
     that share at least one linked entity or informative title token.
4. Distributed-ready sharding:
   - Candidate blocking partitions cleanly by `(day_bucket, country_code)` or
     primary entity shard, allowing stateless worker pools consuming a queue
     (`publications.created`) with tiny per-shard in-memory centroid caches.
"""

import hashlib
import json
import math
import re
import time
import unicodedata
import uuid
from collections import defaultdict
from collections.abc import Sequence
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta

from sqlalchemy import and_, or_, text
from sqlalchemy import select as sa_select
from sqlmodel import col, select
from sqlmodel.ext.asyncio.session import AsyncSession

from app.models.connection import Connection, ConnectionLabel
from app.models.entity import Entity, EntityType
from app.models.similarity import EntityVector
from app.services.freshness import recompute_entity_scores

PUB_VECTOR_DIM = 128
PUB_VECTOR_VERSION = "pub_embed_v1"
EVENT_VECTOR_VERSION = "event_embed_v1"

_LATIN_TRANSLIT = str.maketrans(
    {
        "ł": "l",
        "Ł": "L",
        "ß": "ss",
        "ø": "o",
        "Ø": "O",
        "æ": "ae",
        "Æ": "AE",
        "œ": "oe",
        "Œ": "OE",
        "đ": "d",
        "Đ": "D",
    }
)
_WORD_RE = re.compile(r"[a-z0-9]{3,}")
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
        "will",
        "after",
        "before",
        "over",
        "under",
        "into",
        "about",
        "says",
        "said",
        "new",
        "news",
        "report",
        "reports",
        "reported",
        "published",
        "nie",
        "jest",
        "oraz",
        "przez",
        "dla",
        "jak",
        "jako",
        "tylko",
        "tak",
        "czy",
        "der",
        "die",
        "das",
        "und",
        "mit",
        "von",
        "fur",
        "auf",
        "aus",
        "den",
        "des",
        "les",
        "pour",
        "avec",
        "dans",
        "sur",
        "par",
        "une",
        "que",
        "qui",
        "del",
        "las",
        "los",
        "por",
        "con",
        "una",
        "para",
        "che",
        "per",
        "della",
    }
)


@dataclass(frozen=True)
class EventClusteringStats:
    """Telemetry returned by an event-clustering pipeline run."""

    mode: str
    publications_scanned: int
    publications_embedded: int
    candidate_events_loaded: int
    events_embedded: int
    links_created: int
    publications_grouped: int
    events_enriched: int
    vector_dim: int
    vector_version: str
    duration_ms: float


def _fold_text(raw: str | None) -> str:
    if not raw:
        return ""
    translit = raw.translate(_LATIN_TRANSLIT)
    nfkd = unicodedata.normalize("NFKD", translit)
    ascii_str = "".join(ch for ch in nfkd if not unicodedata.combining(ch))
    return ascii_str.lower()


def extract_blocking_tokens(
    title: str | None, description: str | None = None
) -> set[str]:
    """Extract informative folded words (len >= 4) used for fast inverted-index blocking."""
    folded = _fold_text(f"{title or ''} {description or ''}")
    return {w for w in _WORD_RE.findall(folded) if len(w) >= 4 and w not in _STOPWORDS}


def build_hybrid_embedding(
    *,
    title: str | None,
    description: str | None,
    country_code: str | None,
    timestamp: datetime | None,
    linked_entity_ids: Sequence[uuid.UUID] = (),
    dim: int = PUB_VECTOR_DIM,
) -> tuple[list[float], int]:
    """Build a deterministic 128-dim L2-normalized hybrid embedding (pure Python, <0.2ms).

    Channels:
    - Lexical semantic (0.50): word unigrams, adjacent bigrams, and 4-char subword n-grams
      so inflected European words ("trzaskowski" / "trzaskowskiego") match smoothly.
    - Linked entities (0.35): canonical Person/Org/Place IDs for cross-lingual matching.
    - Geo & temporal window (0.15): country code + overlapping 3-day buckets.
    """
    vec = [0.0] * dim

    folded_title = _fold_text(title)
    folded_desc = _fold_text(description)
    title_words = [w for w in _WORD_RE.findall(folded_title) if w not in _STOPWORDS]
    desc_words = [w for w in _WORD_RE.findall(folded_desc) if w not in _STOPWORDS][:25]

    # Lexical channel (title weighted 2x over description)
    lex_features: dict[str, float] = {}
    for w in title_words:
        lex_features[f"w:{w}"] = lex_features.get(f"w:{w}", 0.0) + 1.5
        if len(w) >= 4:
            # Prefix stems + 4-char n-grams align inflected Polish/European roots
            # (e.g. tusk/tuska, sikorski/sikorskiego, warszawie/warszawa, obronie/obrone).
            lex_features[f"p4:{w[:4]}"] = lex_features.get(f"p4:{w[:4]}", 0.0) + 1.4
            if len(w) >= 5:
                lex_features[f"p5:{w[:5]}"] = lex_features.get(f"p5:{w[:5]}", 0.0) + 1.6
            for idx in range(min(len(w) - 3, 6)):
                ng = w[idx : idx + 4]
                lex_features[f"c:{ng}"] = lex_features.get(f"c:{ng}", 0.0) + 0.75
    for i in range(len(title_words) - 1):
        bg = f"{title_words[i]}_{title_words[i + 1]}"
        lex_features[f"b:{bg}"] = lex_features.get(f"b:{bg}", 0.0) + 1.2
    for w in desc_words:
        lex_features[f"w:{w}"] = lex_features.get(f"w:{w}", 0.0) + 0.6
        if len(w) >= 4:
            lex_features[f"p4:{w[:4]}"] = lex_features.get(f"p4:{w[:4]}", 0.0) + 0.5
        if len(w) >= 5:
            lex_features[f"p5:{w[:5]}"] = lex_features.get(f"p5:{w[:5]}", 0.0) + 0.6

    ent_feats = {f"e:{eid}": 1.0 for eid in linked_entity_ids}

    geo_feats: dict[str, float] = {}
    if country_code:
        geo_feats[f"cc:{country_code.upper()}"] = 1.0
    if timestamp is not None:
        day_ord = timestamp.replace(tzinfo=None).toordinal()
        # Overlapping 3-day buckets smooth midnight & multi-day story boundaries
        geo_feats[f"d:{day_ord // 3}"] = 1.0
        geo_feats[f"d2:{(day_ord + 1) // 3}"] = 0.7

    # Partition the 128 dims into 3 orthogonal subspaces so channels never hash-collide,
    # and scale each L2-normalized channel by sqrt(variance_share) for exact cosine weights:
    # 50% lexical (64 dims) + 35% linked entities (44 dims) + 15% geo/time (20 dims).
    lex_dim = max(1, dim // 2)
    ent_dim = max(1, (dim * 11) // 32)
    geo_dim = max(1, dim - lex_dim - ent_dim)

    def _project_subspace(
        feats: dict[str, float],
        *,
        offset: int,
        width: int,
        energy_weight: float,
    ) -> int:
        if not feats or width <= 0:
            return 0
        sub = [0.0] * width
        for key, val in feats.items():
            digest = hashlib.blake2b(key.encode("utf-8"), digest_size=8).digest()
            bucket = int.from_bytes(digest[:4], "little") % width
            sign = 1.0 if (digest[4] & 1) == 0 else -1.0
            sub[bucket] += sign * val
        sub_norm = math.sqrt(sum(x * x for x in sub))
        if sub_norm <= 0.0:
            return 0
        scale = math.sqrt(energy_weight) / sub_norm
        for i, val in enumerate(sub):
            vec[offset + i] = val * scale
        return len(feats)

    feature_count = 0
    feature_count += _project_subspace(
        lex_features, offset=0, width=lex_dim, energy_weight=0.50
    )
    feature_count += _project_subspace(
        ent_feats, offset=lex_dim, width=ent_dim, energy_weight=0.35
    )
    feature_count += _project_subspace(
        geo_feats, offset=lex_dim + ent_dim, width=geo_dim, energy_weight=0.15
    )

    vec_norm = math.sqrt(sum(x * x for x in vec))
    if vec_norm > 0.0:
        vec = [round(x / vec_norm, 5) for x in vec]
    return vec, feature_count


def cosine_similarity(a: Sequence[float], b: Sequence[float]) -> float:
    """Dot product of two L2-normalized dense embeddings clamped to [0, 1]."""
    if len(a) != len(b):
        return 0.0
    dot = sum(x * y for x, y in zip(a, b, strict=True))
    return max(0.0, min(1.0, dot))


def compute_publication_event_match_score(
    *,
    pub_vec: Sequence[float],
    event_vec: Sequence[float],
    pub_entities: set[uuid.UUID],
    event_entities: set[uuid.UUID],
    pub_time: datetime | None,
    event_time: datetime | None,
    max_time_gap_hours: float = 96.0,
) -> float:
    """Combine embedding cosine, entity overlap, and temporal proximity into [0, 1]."""
    if pub_time is not None and event_time is not None:
        gap_hours = (
            abs(
                (
                    pub_time.replace(tzinfo=None) - event_time.replace(tzinfo=None)
                ).total_seconds()
            )
            / 3600.0
        )
        if gap_hours > max_time_gap_hours:
            return 0.0
        time_sim = math.exp(-gap_hours / 36.0)
    else:
        time_sim = 0.5

    cos_sim = cosine_similarity(pub_vec, event_vec)
    if pub_entities and event_entities:
        inter = len(pub_entities & event_entities)
        union = len(pub_entities | event_entities)
        ent_sim = (inter / union) if union > 0 else 0.0
        return round(0.55 * cos_sim + 0.30 * ent_sim + 0.15 * time_sim, 4)

    # When one side has no linked people/orgs yet, lean cleanly on semantic + time similarity
    return round(0.80 * cos_sim + 0.20 * time_sim, 4)


async def _upsert_entity_vectors(
    session: AsyncSession,
    rows: list[tuple[uuid.UUID, int, str, float, int, str, datetime]],
) -> None:
    if not rows:
        return
    dialect_name = session.get_bind().dialect.name
    if dialect_name in {"cockroachdb", "postgresql"}:
        for offset in range(0, len(rows), 500):
            chunk = rows[offset : offset + 500]
            await session.execute(
                text(
                    """
                    INSERT INTO entity_vector
                        (entity_id, vector_dim, vector_json, norm, feature_count, vector_version, updated_at)
                    SELECT
                        u.entity_id, u.vector_dim, u.vector_json, u.norm,
                        u.feature_count, u.vector_version, u.updated_at
                    FROM unnest(
                        CAST(:ids AS uuid[]),
                        CAST(:dims AS int4[]),
                        CAST(:jsons AS text[]),
                        CAST(:norms AS float8[]),
                        CAST(:fcounts AS int4[]),
                        CAST(:versions AS text[]),
                        CAST(:updated_ats AS timestamp[])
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
                    "jsons": [r[2] for r in chunk],
                    "norms": [r[3] for r in chunk],
                    "fcounts": [r[4] for r in chunk],
                    "versions": [r[5] for r in chunk],
                    "updated_ats": [r[6] for r in chunk],
                },
            )
    else:
        ids = [r[0] for r in rows]
        existing = {
            v.entity_id: v
            for v in (
                await session.exec(
                    select(EntityVector).where(col(EntityVector.entity_id).in_(ids))
                )
            ).all()
        }
        for eid, dim, vjson, norm, fcnt, ver, upd in rows:
            cur = existing.get(eid)
            if cur is None:
                session.add(
                    EntityVector(
                        entity_id=eid,
                        vector_dim=dim,
                        vector_json=vjson,
                        norm=norm,
                        feature_count=fcnt,
                        vector_version=ver,
                        updated_at=upd,
                    )
                )
            else:
                cur.vector_dim = dim
                cur.vector_json = vjson
                cur.norm = norm
                cur.feature_count = fcnt
                cur.vector_version = ver
                cur.updated_at = upd
                session.add(cur)


async def cluster_publications_into_events(
    session: AsyncSession,
    *,
    publication_ids: Sequence[uuid.UUID] | None = None,
    lookback_hours: float = 72.0,
    min_similarity: float = 0.62,
    max_events_per_publication: int = 3,
    max_publications: int = 2000,
    only_unembedded: bool = True,
    recompute_touched_weights: bool = True,
    now: datetime | None = None,
    commit: bool = True,
) -> EventClusteringStats:
    """Embed active/new publications and link related publications to matching Events.

    - Event-driven mode (`publication_ids` provided): embeds ONLY the specified new
      publication(s) and matches them against active events within ±`lookback_hours`.
    - Incremental mode (`publication_ids=None`, `only_unembedded=True`): scans ONLY
      publications from the last `lookback_hours` that do not yet have a `pub_embed_v1`
      row in `entity_vector`, keeping old events frozen and avoiding redundant work.
    """
    t0 = time.perf_counter()
    ref_now = (now or datetime.now(UTC)).replace(tzinfo=None)
    mode = (
        "event_driven"
        if publication_ids is not None
        else ("incremental" if only_unembedded else "window_refresh")
    )

    # 1. Load target publications (never scanning old history)
    if publication_ids is not None:
        id_list = list(dict.fromkeys(publication_ids))
        if not id_list:
            return EventClusteringStats(
                mode=mode,
                publications_scanned=0,
                publications_embedded=0,
                candidate_events_loaded=0,
                events_embedded=0,
                links_created=0,
                publications_grouped=0,
                events_enriched=0,
                vector_dim=PUB_VECTOR_DIM,
                vector_version=PUB_VECTOR_VERSION,
                duration_ms=0.0,
            )
        target_pubs = list(
            (
                await session.exec(
                    select(Entity).where(
                        (col(Entity.type) == EntityType.publication)
                        & col(Entity.id).in_(id_list)
                    )
                )
            ).all()
        )
    else:
        pub_cutoff = ref_now - timedelta(hours=lookback_hours)
        pub_stmt = select(Entity).where(
            (col(Entity.type) == EntityType.publication)
            & (
                or_(
                    col(Entity.published_at) >= pub_cutoff,
                    and_(
                        col(Entity.published_at).is_(None),
                        col(Entity.ingested_at) >= pub_cutoff,
                    ),
                )
            )
        )
        if only_unembedded:
            pub_stmt = pub_stmt.outerjoin(
                EntityVector,
                and_(
                    col(EntityVector.entity_id) == col(Entity.id),
                    col(EntityVector.vector_version) == PUB_VECTOR_VERSION,
                ),
            ).where(col(EntityVector.entity_id).is_(None))
        pub_stmt = pub_stmt.order_by(
            col(Entity.published_at).desc().nulls_last()
        ).limit(max_publications)
        target_pubs = list((await session.exec(pub_stmt)).all())

    if not target_pubs:
        return EventClusteringStats(
            mode=mode,
            publications_scanned=0,
            publications_embedded=0,
            candidate_events_loaded=0,
            events_embedded=0,
            links_created=0,
            publications_grouped=0,
            events_enriched=0,
            vector_dim=PUB_VECTOR_DIM,
            vector_version=PUB_VECTOR_VERSION,
            duration_ms=round((time.perf_counter() - t0) * 1000.0, 2),
        )

    # Determine tight active time window covering target publications (±lookback_hours)
    pub_times: list[datetime] = []
    for p in target_pubs:
        pt = p.published_at or p.occurred_at or p.ingested_at
        if pt is not None:
            pub_times.append(pt.replace(tzinfo=None))
    win_start = (min(pub_times) if pub_times else ref_now) - timedelta(
        hours=lookback_hours
    )
    win_end = (max(pub_times) if pub_times else ref_now) + timedelta(
        hours=lookback_hours
    )

    # 2. Load ONLY active candidate Events in [win_start, win_end] (frozen old events skipped!)
    candidate_events = list(
        (
            await session.exec(
                select(Entity)
                .where(
                    (col(Entity.type) == EntityType.event)
                    & (col(Entity.occurred_at).is_not(None))
                    & (col(Entity.occurred_at) >= win_start)
                    & (col(Entity.occurred_at) <= win_end)
                )
                .order_by(col(Entity.occurred_at).desc())
                .limit(6000)
            )
        ).all()
    )

    if not candidate_events:
        # Still persist publication embeddings so they are marked processed
        pub_vec_rows = []
        for p in target_pubs:
            vec, fcnt = build_hybrid_embedding(
                title=p.name,
                description=p.description,
                country_code=p.country_code,
                timestamp=p.published_at or p.occurred_at or p.ingested_at,
            )
            pub_vec_rows.append(
                (
                    p.id,
                    PUB_VECTOR_DIM,
                    json.dumps(vec),
                    1.0,
                    fcnt,
                    PUB_VECTOR_VERSION,
                    ref_now,
                )
            )
        await _upsert_entity_vectors(session, pub_vec_rows)
        if commit:
            await session.commit()
        return EventClusteringStats(
            mode=mode,
            publications_scanned=len(target_pubs),
            publications_embedded=len(pub_vec_rows),
            candidate_events_loaded=0,
            events_embedded=0,
            links_created=0,
            publications_grouped=0,
            events_enriched=0,
            vector_dim=PUB_VECTOR_DIM,
            vector_version=PUB_VECTOR_VERSION,
            duration_ms=round((time.perf_counter() - t0) * 1000.0, 2),
        )

    pub_ids_set = {p.id for p in target_pubs}
    event_ids_set = {e.id for e in candidate_events}
    event_by_id = {e.id: e for e in candidate_events}

    # 3. Hydrate linked entities (Person/Org/Place) & existing Publication->Event links in 2 indexed queries
    pub_entity_links: dict[uuid.UUID, set[uuid.UUID]] = defaultdict(set)
    existing_pub_events: dict[uuid.UUID, set[uuid.UUID]] = defaultdict(set)
    pub_id_list = list(pub_ids_set)
    for offset in range(0, len(pub_id_list), 1000):
        chunk_ids = pub_id_list[offset : offset + 1000]
        rows = (
            await session.execute(
                sa_select(
                    col(Connection.source_id),
                    col(Connection.target_id),
                    col(Connection.target_type),
                ).where(
                    (col(Connection.source_id).in_(chunk_ids))
                    & (col(Connection.label) == ConnectionLabel.MENTIONS.value)
                )
            )
        ).all()
        for src_id, dst_id, dst_type in rows:
            if dst_type == EntityType.event.value or dst_id in event_ids_set:
                existing_pub_events[src_id].add(dst_id)
            else:
                pub_entity_links[src_id].add(dst_id)

    event_entity_links: dict[uuid.UUID, set[uuid.UUID]] = defaultdict(set)
    ev_id_list = list(event_ids_set)
    for offset in range(0, len(ev_id_list), 1000):
        chunk_ids = ev_id_list[offset : offset + 1000]
        # Incoming ATTENDED (Person -> Event)
        in_rows = (
            await session.execute(
                sa_select(col(Connection.source_id), col(Connection.target_id)).where(
                    (col(Connection.target_id).in_(chunk_ids))
                    & (col(Connection.label) == ConnectionLabel.ATTENDED.value)
                )
            )
        ).all()
        for person_id, ev_id in in_rows:
            event_entity_links[ev_id].add(person_id)
        # Outgoing LOCATED_IN (Event -> Place)
        out_rows = (
            await session.execute(
                sa_select(col(Connection.source_id), col(Connection.target_id)).where(
                    (col(Connection.source_id).in_(chunk_ids))
                    & (col(Connection.label) == ConnectionLabel.LOCATED_IN.value)
                )
            )
        ).all()
        for ev_id, place_id in out_rows:
            event_entity_links[ev_id].add(place_id)

    # Propagate entities from already-linked events onto publications (helps cross-link to sibling events!)
    for pid, linked_evs in existing_pub_events.items():
        for ev_id in linked_evs:
            if ev_id in event_entity_links:
                pub_entity_links[pid].update(event_entity_links[ev_id])

    # 4. Load cached event vectors (`event_embed_v1`) and compute only missing ones
    cached_event_vecs: dict[uuid.UUID, list[float]] = {}
    for offset in range(0, len(ev_id_list), 1000):
        chunk_ids = ev_id_list[offset : offset + 1000]
        v_rows = (
            await session.exec(
                select(EntityVector).where(
                    col(EntityVector.entity_id).in_(chunk_ids)
                    & (col(EntityVector.vector_version) == EVENT_VECTOR_VERSION)
                )
            )
        ).all()
        for vr in v_rows:
            try:
                parsed_v = json.loads(vr.vector_json)
                if isinstance(parsed_v, list) and len(parsed_v) == PUB_VECTOR_DIM:
                    cached_event_vecs[vr.entity_id] = [float(x) for x in parsed_v]
            except ValueError:
                continue

    event_vecs: dict[uuid.UUID, list[float]] = {}
    new_event_vec_rows: list[tuple[uuid.UUID, int, str, float, int, str, datetime]] = []
    # Build inverted blocking indexes over candidate events: entity -> events & token -> events
    events_by_entity: dict[uuid.UUID, list[uuid.UUID]] = defaultdict(list)
    events_by_token: dict[str, list[uuid.UUID]] = defaultdict(list)

    for ev in candidate_events:
        ev_ents = event_entity_links.get(ev.id, set())
        if ev.id in cached_event_vecs:
            event_vecs[ev.id] = cached_event_vecs[ev.id]
        else:
            vec, fcnt = build_hybrid_embedding(
                title=ev.name,
                description=ev.description,
                country_code=ev.country_code,
                timestamp=ev.occurred_at,
                linked_entity_ids=list(ev_ents),
            )
            event_vecs[ev.id] = vec
            new_event_vec_rows.append(
                (
                    ev.id,
                    PUB_VECTOR_DIM,
                    json.dumps(vec),
                    1.0,
                    fcnt,
                    EVENT_VECTOR_VERSION,
                    ref_now,
                )
            )
        for linked_eid in ev_ents:
            events_by_entity[linked_eid].append(ev.id)
        for tok in extract_blocking_tokens(ev.name):
            # Cap ultra-common tokens to keep blocking O(1)
            if len(events_by_token[tok]) < 150:
                events_by_token[tok].append(ev.id)

    # 5. Embed target publications and match each against ONLY blocked candidate events
    pub_vec_rows = []
    new_connections: list[Connection] = []
    touched_entities: set[uuid.UUID] = set()
    grouped_pubs: set[uuid.UUID] = set()
    enriched_events: set[uuid.UUID] = set()

    for pub in target_pubs:
        p_ents = pub_entity_links.get(pub.id, set())
        p_time = pub.published_at or pub.occurred_at or pub.ingested_at
        p_vec, p_fcnt = build_hybrid_embedding(
            title=pub.name,
            description=pub.description,
            country_code=pub.country_code,
            timestamp=p_time,
            linked_entity_ids=list(p_ents),
        )
        pub_vec_rows.append(
            (
                pub.id,
                PUB_VECTOR_DIM,
                json.dumps(p_vec),
                1.0,
                p_fcnt,
                PUB_VECTOR_VERSION,
                ref_now,
            )
        )

        # Candidate blocking: share >=1 entity OR >=2 informative title tokens
        cand_scores: dict[uuid.UUID, int] = defaultdict(int)
        for eid in p_ents:
            for ev_id in events_by_entity.get(eid, ()):
                cand_scores[ev_id] += 2
        for tok in extract_blocking_tokens(pub.name):
            for ev_id in events_by_token.get(tok, ()):
                cand_scores[ev_id] += 1

        already_linked = existing_pub_events.get(pub.id, set())
        scored_matches: list[tuple[float, uuid.UUID]] = []
        for ev_id, block_hits in cand_scores.items():
            if block_hits < 2 or ev_id in already_linked:
                continue
            ev = event_by_id[ev_id]
            sim = compute_publication_event_match_score(
                pub_vec=p_vec,
                event_vec=event_vecs[ev_id],
                pub_entities=p_ents,
                event_entities=event_entity_links.get(ev_id, set()),
                pub_time=p_time,
                event_time=ev.occurred_at,
            )
            if sim >= min_similarity:
                scored_matches.append((sim, ev_id))

        if not scored_matches:
            continue

        scored_matches.sort(key=lambda pair: pair[0], reverse=True)
        for sim, ev_id in scored_matches[:max_events_per_publication]:
            ev = event_by_id[ev_id]
            eff_at = (p_time or ev.occurred_at or ref_now).replace(tzinfo=None)
            conn_id = uuid.uuid5(
                uuid.NAMESPACE_URL,
                f"caatch:cluster_mention:{pub.id}:{ev_id}",
            )
            new_connections.append(
                Connection(
                    id=conn_id,
                    source_id=pub.id,
                    target_id=ev_id,
                    label=ConnectionLabel.MENTIONS,
                    description=f"Clustered coverage (similarity {sim:.2f})",
                    source_type=EntityType.publication.value,
                    target_type=EntityType.event.value,
                    effective_at=eff_at,
                )
            )
            already_linked.add(ev_id)
            grouped_pubs.add(pub.id)
            enriched_events.add(ev_id)
            touched_entities.add(pub.id)
            touched_entities.add(ev_id)

    # 6. Persist vectors & new MENTIONS connections cleanly (idempotent)
    await _upsert_entity_vectors(session, new_event_vec_rows + pub_vec_rows)

    links_created = 0
    if new_connections:
        conn_ids = [c.id for c in new_connections]
        existing_cids = set(
            (
                await session.exec(
                    select(col(Connection.id)).where(col(Connection.id).in_(conn_ids))
                )
            ).all()
        )
        for conn in new_connections:
            if conn.id not in existing_cids:
                session.add(conn)
                links_created += 1

    if commit:
        await session.commit()

    if links_created > 0 and recompute_touched_weights and touched_entities:
        await recompute_entity_scores(
            session, list(touched_entities), now=ref_now, commit=commit
        )

    duration_ms = round((time.perf_counter() - t0) * 1000.0, 2)
    return EventClusteringStats(
        mode=mode,
        publications_scanned=len(target_pubs),
        publications_embedded=len(pub_vec_rows),
        candidate_events_loaded=len(candidate_events),
        events_embedded=len(new_event_vec_rows),
        links_created=links_created,
        publications_grouped=len(grouped_pubs),
        events_enriched=len(enriched_events),
        vector_dim=PUB_VECTOR_DIM,
        vector_version=PUB_VECTOR_VERSION,
        duration_ms=duration_ms,
    )
