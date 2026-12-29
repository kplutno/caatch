"""Backend Publication Engine: promotes raw article sources into first-class `Publication` entities."""

import logging
import time
import uuid
from dataclasses import dataclass
from datetime import UTC, datetime
from urllib.parse import parse_qsl, urlencode, urlparse, urlunparse

from sqlalchemy.dialects.postgresql import insert as pg_insert
from sqlmodel import col, select
from sqlmodel.ext.asyncio.session import AsyncSession

from caatch_pipelines.db_models import (
    Connection,
    ConnectionLabel,
    Entity,
    EntityType,
    SourceReference,
)
from caatch_pipelines.jobs.weight_pipeline import run_link_weight_pipeline

_logger = logging.getLogger("caatch_pipelines.publication_engine")

_PUBLICATION_NAMESPACE = uuid.UUID("a3f7d82e-5c11-4b90-8e42-7f9c12ab34de")
_TRACKING_PARAMS: frozenset[str] = frozenset(
    {
        "fbclid",
        "gclid",
        "dclid",
        "msclkid",
        "mc_cid",
        "mc_eid",
        "ocid",
        "ref",
        "src",
        "si",
    }
)
_PUBLISHER_MAP: dict[str, str] = {
    "reuters.com": "Reuters",
    "apnews.com": "Associated Press",
    "bbc.com": "BBC",
    "bbc.co.uk": "BBC",
    "politico.eu": "Politico Europe",
    "politico.com": "Politico",
    "euronews.com": "Euronews",
    "dw.com": "Deutsche Welle",
    "france24.com": "France 24",
    "nytimes.com": "The New York Times",
    "washingtonpost.com": "The Washington Post",
    "theguardian.com": "The Guardian",
    "ft.com": "Financial Times",
    "bloomberg.com": "Bloomberg",
    "cnn.com": "CNN",
    "pap.pl": "PAP",
    "tvn24.pl": "TVN24",
    "onet.pl": "Onet",
    "rp.pl": "Rzeczpospolita",
    "notesfrompoland.com": "Notes from Poland",
}


@dataclass(frozen=True)
class PromotionStats:
    sources_scanned: int
    publications_created: int
    mentions_created: int
    duration_ms: float


def canonicalize_publication_url(raw_url: str) -> str:
    cleaned = raw_url.strip()
    if not cleaned:
        return ""
    try:
        parsed = urlparse(cleaned)
    except ValueError:
        return cleaned
    scheme = (parsed.scheme or "https").lower()
    host = (parsed.netloc or "").lower().removeprefix("www.")
    if scheme not in {"http", "https"} or not host:
        return cleaned
    path = parsed.path or "/"
    if path != "/" and path.endswith("/"):
        path = path.rstrip("/")
    kept = sorted(
        (k, v)
        for k, v in parse_qsl(parsed.query, keep_blank_values=False)
        if not k.lower().startswith("utm_") and k.lower() not in _TRACKING_PARAMS
    )
    return urlunparse((scheme, host, path, "", urlencode(kept), ""))


def resolve_outlet(url: str) -> str:
    try:
        host = (urlparse(url).netloc or "").lower().removeprefix("www.")
    except ValueError:
        return "Web"
    if not host:
        return "Web"
    if host in _PUBLISHER_MAP:
        return _PUBLISHER_MAP[host]
    parts = host.split(".")
    if len(parts) >= 2 and ".".join(parts[-2:]) in _PUBLISHER_MAP:
        return _PUBLISHER_MAP[".".join(parts[-2:])]
    return host


async def promote_sources_to_publications(
    session: AsyncSession,
    *,
    limit: int = 5000,
) -> PromotionStats:
    """Promote existing news/reference `SourceReference` rows into `Publication` entities + MENTIONS."""
    t0 = time.perf_counter()
    now_naive = datetime.now(UTC).replace(tzinfo=None)

    src_rows = list(
        (
            await session.exec(
                select(SourceReference)
                .where(
                    col(SourceReference.source_name).in_(
                        ["gdelt_news", "rss_feed", "wikidata_reference"]
                    )
                    & col(SourceReference.target_type).in_(
                        ["event", "person", "organization"]
                    )
                )
                .limit(limit)
            )
        ).all()
    )
    if not src_rows:
        return PromotionStats(0, 0, 0, 0.0)

    # Precompute candidate canonical URLs and deterministic IDs so we ONLY query indexed subsets
    # (never full-scanning 60k+ publications or 160k+ MENTIONS connections!)
    src_candidates: list[tuple[SourceReference, str, uuid.UUID]] = []
    cand_pub_ids: set[uuid.UUID] = set()
    cand_urls: set[str] = set()
    cand_target_ids: set[uuid.UUID] = set()
    for src in src_rows:
        canon_url = canonicalize_publication_url(src.url)
        if not canon_url.startswith(("http://", "https://")):
            continue
        pub_id = uuid.uuid5(_PUBLICATION_NAMESPACE, canon_url)
        src_candidates.append((src, canon_url, pub_id))
        cand_pub_ids.add(pub_id)
        cand_urls.add(canon_url)
        cand_target_ids.add(src.target_id)

    if not src_candidates:
        return PromotionStats(len(src_rows), 0, 0, 0.0)

    target_entities: dict[uuid.UUID, Entity] = {}
    target_id_list = list(cand_target_ids)
    for off in range(0, len(target_id_list), 500):
        for e in (
            await session.exec(
                select(Entity).where(
                    col(Entity.id).in_(target_id_list[off : off + 500])
                )
            )
        ).all():
            target_entities[e.id] = e

    # Load existing publications strictly by candidate PKs and URLs (prevents Entity PK collisions)
    pub_by_url: dict[str, Entity] = {}
    pub_by_id: dict[uuid.UUID, Entity] = {}
    pub_id_list = list(cand_pub_ids)
    for off in range(0, len(pub_id_list), 500):
        for p in (
            await session.exec(
                select(Entity).where(col(Entity.id).in_(pub_id_list[off : off + 500]))
            )
        ).all():
            pub_by_id[p.id] = p
            if p.url:
                pub_by_url[canonicalize_publication_url(p.url)] = p
    url_list = [u for u in cand_urls if u not in pub_by_url]
    for off in range(0, len(url_list), 500):
        for p in (
            await session.exec(
                select(Entity).where(
                    (col(Entity.type) == EntityType.publication)
                    & col(Entity.url).in_(url_list[off : off + 500])
                )
            )
        ).all():
            pub_by_id[p.id] = p
            if p.url:
                pub_by_url[canonicalize_publication_url(p.url)] = p

    # Pre-check existing MENTIONS connections strictly by deterministic PK AND (source_id, target_id)
    cand_conn_ids: set[uuid.UUID] = set()
    resolved_pub_ids: set[uuid.UUID] = set()
    for src, canon_url, det_pub_id in src_candidates:
        if src.target_id not in target_entities:
            continue
        existing_pub = pub_by_url.get(canon_url) or pub_by_id.get(det_pub_id)
        eff_pub_id = existing_pub.id if existing_pub is not None else det_pub_id
        resolved_pub_ids.add(eff_pub_id)
        cand_conn_ids.add(
            uuid.uuid5(_PUBLICATION_NAMESPACE, f"MENTIONS:{eff_pub_id}:{src.target_id}")
        )

    existing_conn_ids: set[uuid.UUID] = set()
    existing_mentions: set[tuple[uuid.UUID, uuid.UUID]] = set()
    conn_id_list = list(cand_conn_ids)
    for off in range(0, len(conn_id_list), 500):
        for cid, sid, tid in (
            await session.exec(
                select(
                    col(Connection.id),
                    col(Connection.source_id),
                    col(Connection.target_id),
                ).where(col(Connection.id).in_(conn_id_list[off : off + 500]))
            )
        ).all():
            existing_conn_ids.add(cid)
            existing_mentions.add((sid, tid))
    res_pub_list = list(resolved_pub_ids)
    for off in range(0, len(res_pub_list), 500):
        for cid, sid, tid in (
            await session.exec(
                select(
                    col(Connection.id),
                    col(Connection.source_id),
                    col(Connection.target_id),
                ).where(
                    (col(Connection.source_id).in_(res_pub_list[off : off + 500]))
                    & (col(Connection.label) == ConnectionLabel.MENTIONS.value)
                )
            )
        ).all():
            existing_conn_ids.add(cid)
            existing_mentions.add((sid, tid))

    pubs_created = 0
    mentions_created = 0
    touched_ids: set[uuid.UUID] = set()
    pending_publications: list[Entity] = []
    pending_connections: list[Connection] = []

    for src, canon_url, det_pub_id in src_candidates:
        target_ent = target_entities.get(src.target_id)
        if target_ent is None:
            continue

        existing_pub = pub_by_url.get(canon_url) or pub_by_id.get(det_pub_id)
        if existing_pub is None:
            pub_id = det_pub_id
            outlet = resolve_outlet(canon_url)
            raw_title = (src.title or "").strip()
            if ":" in raw_title and raw_title.split(":", 1)[0].strip().lower() in {
                outlet.lower(),
                urlparse(canon_url).netloc.lower().removeprefix("www."),
            }:
                clean_title = raw_title.split(":", 1)[1].strip() or target_ent.name
            else:
                clean_title = raw_title or target_ent.name

            # Keep article published_at strictly separate from the event's occurred_at
            article_published_at = src.published_at or src.fetched_at
            pub_ent = Entity(
                id=pub_id,
                type=EntityType.publication,
                external_id=f"pub:{pub_id.hex[:12]}",
                name=clean_title[:220],
                description=f"Published by {outlet}",
                url=canon_url,
                publisher=outlet,
                country_code=target_ent.country_code,
                country_name=target_ent.country_name,
                region=target_ent.region,
                city=target_ent.city,
                occurred_at=None,
                published_at=article_published_at,
                source_updated_at=src.source_updated_at,
                ingested_at=now_naive,
                origin="ingested",
            )
            pending_publications.append(pub_ent)
            pub_by_url[canon_url] = pub_ent
            pub_by_id[pub_id] = pub_ent
            pubs_created += 1
            touched_ids.add(pub_id)
        else:
            pub_id = existing_pub.id
            changed = False
            if existing_pub.published_at is None and src.published_at is not None:
                existing_pub.published_at = src.published_at
                changed = True
            candidate_updated = src.source_updated_at or (
                src.fetched_at
                if existing_pub.ingested_at
                and src.fetched_at > existing_pub.ingested_at
                else None
            )
            if candidate_updated is not None and (
                existing_pub.source_updated_at is None
                or candidate_updated > existing_pub.source_updated_at
            ):
                existing_pub.source_updated_at = candidate_updated
                changed = True
            if changed:
                session.add(existing_pub)

        conn_id = uuid.uuid5(
            _PUBLICATION_NAMESPACE, f"MENTIONS:{pub_id}:{target_ent.id}"
        )
        if (
            pub_id,
            target_ent.id,
        ) not in existing_mentions and conn_id not in existing_conn_ids:
            pending_connections.append(
                Connection(
                    id=conn_id,
                    source_id=pub_id,
                    target_id=target_ent.id,
                    source_type=EntityType.publication.value,
                    target_type=str(getattr(target_ent.type, "value", target_ent.type)),
                    effective_at=(
                        src.published_at
                        or target_ent.ended_at
                        or target_ent.published_at
                        or target_ent.occurred_at
                    ),
                    label=ConnectionLabel.MENTIONS,
                    description=f"Mentions {getattr(target_ent.type, 'value', target_ent.type)}",
                    origin="ingested",
                )
            )
            existing_mentions.add((pub_id, target_ent.id))
            existing_conn_ids.add(conn_id)
            mentions_created += 1
            touched_ids.add(pub_id)
            touched_ids.add(target_ent.id)

    # Flush newly created Publication entities before inserting MENTIONS connections (FK order).
    # On CockroachDB/PostgreSQL, use ON CONFLICT (id) DO NOTHING so concurrent writers can never
    # raise UniqueViolationError on entity_pkey or connection_pkey.
    _logger.info(
        "Promoting publications: scanned=%d candidate_pubs=%d new_pubs=%d new_mentions=%d",
        len(src_rows),
        len(src_candidates),
        pubs_created,
        mentions_created,
    )
    dialect_name = session.get_bind().dialect.name
    use_pg_upsert = dialect_name in {"cockroachdb", "postgresql"}
    try:
        if use_pg_upsert:
            for off in range(0, len(pending_publications), 200):
                batch_pubs = pending_publications[off : off + 200]
                pub_rows = [
                    {
                        "id": p.id,
                        "type": p.type.value
                        if isinstance(p.type, EntityType)
                        else str(p.type),
                        "external_id": p.external_id,
                        "name": p.name,
                        "description": p.description,
                        "url": p.url,
                        "publisher": p.publisher,
                        "country_code": p.country_code,
                        "country_name": p.country_name,
                        "region": p.region,
                        "city": p.city,
                        "occurred_at": p.occurred_at,
                        "published_at": p.published_at,
                        "source_updated_at": p.source_updated_at,
                        "ingested_at": p.ingested_at,
                        "origin": p.origin,
                    }
                    for p in batch_pubs
                ]
                await session.execute(
                    pg_insert(Entity)
                    .values(pub_rows)
                    .on_conflict_do_nothing(index_elements=["id"])
                )
            for off in range(0, len(pending_connections), 200):
                batch_conns = pending_connections[off : off + 200]
                conn_rows = [
                    {
                        "id": c.id,
                        "source_id": c.source_id,
                        "target_id": c.target_id,
                        "source_type": c.source_type,
                        "target_type": c.target_type,
                        "effective_at": c.effective_at,
                        "label": c.label.value
                        if isinstance(c.label, ConnectionLabel)
                        else str(c.label),
                        "description": c.description,
                        "origin": c.origin,
                        "freshness": c.freshness,
                        "weight": c.weight,
                        "smart_rank_score": c.smart_rank_score,
                    }
                    for c in batch_conns
                ]
                await session.execute(
                    pg_insert(Connection)
                    .values(conn_rows)
                    .on_conflict_do_nothing(index_elements=["id"])
                )
        else:
            for pub_obj in pending_publications:
                session.add(pub_obj)
            if pending_publications:
                await session.flush()
            for conn_obj in pending_connections:
                session.add(conn_obj)

        await session.commit()
    except Exception as exc:
        _logger.error(
            "Failed to commit promoted publications (new_pubs=%d, new_mentions=%d): %s",
            pubs_created,
            mentions_created,
            exc,
            exc_info=True,
        )
        raise

    if touched_ids:
        await run_link_weight_pipeline(
            session, entity_ids=list(touched_ids), commit=True
        )

    duration_ms = round((time.perf_counter() - t0) * 1000.0, 2)
    _logger.info(
        "Completed publication promotion in %.1fms (pubs_created=%d, mentions_created=%d)",
        duration_ms,
        pubs_created,
        mentions_created,
    )
    return PromotionStats(
        sources_scanned=len(src_rows),
        publications_created=pubs_created,
        mentions_created=mentions_created,
        duration_ms=duration_ms,
    )
