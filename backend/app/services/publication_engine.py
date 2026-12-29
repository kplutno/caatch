"""Backend Publication Engine: promotes raw article sources into first-class `Publication` entities."""

import time
import uuid
from dataclasses import dataclass
from datetime import UTC, datetime
from urllib.parse import parse_qsl, urlencode, urlparse, urlunparse

from sqlmodel import col, select
from sqlmodel.ext.asyncio.session import AsyncSession

from app.models.connection import Connection, ConnectionLabel
from app.models.entity import Entity, EntityType
from app.models.source import SourceReference
from app.services.weight_pipeline import run_link_weight_pipeline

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

    # Load existing publications by canonical URL + existing target entities
    existing_pubs = (
        await session.exec(
            select(Entity).where(col(Entity.type) == EntityType.publication)
        )
    ).all()
    pub_by_url: dict[str, Entity] = {
        canonicalize_publication_url(p.url): p for p in existing_pubs if p.url
    }

    target_ids = list({s.target_id for s in src_rows})
    target_entities = {
        e.id: e
        for e in (
            await session.exec(select(Entity).where(col(Entity.id).in_(target_ids)))
        ).all()
    }

    existing_mentions = {
        (c.source_id, c.target_id)
        for c in (
            await session.exec(
                select(Connection).where(
                    col(Connection.label) == ConnectionLabel.MENTIONS.value
                )
            )
        ).all()
    }

    pubs_created = 0
    mentions_created = 0
    touched_ids: set[uuid.UUID] = set()
    pending_connections: list[Connection] = []

    for src in src_rows:
        target_ent = target_entities.get(src.target_id)
        if target_ent is None:
            continue
        canon_url = canonicalize_publication_url(src.url)
        if not canon_url.startswith(("http://", "https://")):
            continue

        existing_pub = pub_by_url.get(canon_url)
        if existing_pub is None:
            pub_id = uuid.uuid5(_PUBLICATION_NAMESPACE, canon_url)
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
            session.add(pub_ent)
            pub_by_url[canon_url] = pub_ent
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

        if (pub_id, target_ent.id) not in existing_mentions:
            conn_id = uuid.uuid5(
                _PUBLICATION_NAMESPACE, f"MENTIONS:{pub_id}:{target_ent.id}"
            )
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
            mentions_created += 1
            touched_ids.add(pub_id)
            touched_ids.add(target_ent.id)

    # Flush newly created Publication entities before inserting MENTIONS connections (FK order)
    if pubs_created > 0:
        await session.flush()
    for conn_obj in pending_connections:
        session.add(conn_obj)

    await session.commit()
    if touched_ids:
        await run_link_weight_pipeline(
            session, entity_ids=list(touched_ids), commit=True
        )

    duration_ms = round((time.perf_counter() - t0) * 1000.0, 2)
    return PromotionStats(
        sources_scanned=len(src_rows),
        publications_created=pubs_created,
        mentions_created=mentions_created,
        duration_ms=duration_ms,
    )
