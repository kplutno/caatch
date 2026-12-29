"""Curated Media Outlet Credibility & Political Leaning Registry + Publication Enrichment.

Provides:
- A transparent, moderator-overridable starter registry of ~60 Polish, European, US,
  and international news outlets with political leaning (`left`..`right`) and
  factual reliability (`0.0`..`1.0`).
- Domain + publisher-alias resolver for mapping raw URLs and publisher strings to
  canonical `MediaOutlet` rows.
- Batched enrichment helper that tags `Publication` entities with `media_leaning`
  and `media_reliability` so link-weighting and quality pipelines can incorporate
  source quality and cross-spectrum corroboration.
"""

import logging
from dataclasses import dataclass
from datetime import UTC, datetime
from urllib.parse import urlparse

from sqlalchemy import select as sa_select
from sqlalchemy import text
from sqlmodel import col, select
from sqlmodel.ext.asyncio.session import AsyncSession

from caatch_pipelines.db_models import (
    Entity,
    EntityType,
    MediaOutlet,
    PoliticalLeaning,
    ReliabilityTier,
)
from caatch_pipelines.reference_data import load_media_outlets_yaml

_logger = logging.getLogger("caatch_pipelines.media_registry")


@dataclass(frozen=True)
class MediaOutletSeed:
    domain: str
    name: str
    aliases: tuple[str, ...]
    country_code: str
    leaning: PoliticalLeaning
    leaning_score: float
    tier: ReliabilityTier
    reliability_score: float
    is_state_media: bool = False
    notes: str = ""


# Transparent starter ratings grounded in widely cited media factuality/bias frameworks
# (MBFC / Ad Fontes / AllSides / Polish press classifications). Moderators can override
# any outlet via `/admin` (setting `human_verified=True`, which seed refreshes preserve).
STARTER_MEDIA_OUTLETS: tuple[MediaOutletSeed, ...] = tuple(
    MediaOutletSeed(
        domain=str(item["domain"]),
        name=str(item["name"]),
        aliases=tuple(str(a) for a in (item.get("aliases") or ())),
        country_code=str(item.get("country_code") or ""),
        leaning=PoliticalLeaning(str(item.get("political_leaning") or "unknown")),
        leaning_score=float(item.get("leaning_score", 0.0)),
        tier=ReliabilityTier(str(item.get("reliability_tier") or "unrated")),
        reliability_score=float(item.get("reliability_score", 0.5)),
        is_state_media=bool(item.get("is_state_media", False)),
        notes=str(item.get("notes") or ""),
    )
    for item in load_media_outlets_yaml()
)


def extract_domain(url: str | None) -> str | None:
    """Normalize a URL into its canonical lowercase host (stripping `www.`)."""
    if not url:
        return None
    raw = url.strip()
    if not raw:
        return None
    if "://" not in raw:
        raw = "https://" + raw
    try:
        host = (urlparse(raw).hostname or "").lower().strip(".")
    except ValueError:
        return None
    if not host:
        return None
    for prefix in ("www.", "m.", "amp.", "mobile."):
        host = host.removeprefix(prefix)
    return host or None


def build_outlet_lookup(
    outlets: list[MediaOutlet],
) -> tuple[dict[str, MediaOutlet], dict[str, MediaOutlet]]:
    """Build `(by_domain, by_alias)` dicts for O(1) resolution."""
    by_domain: dict[str, MediaOutlet] = {}
    by_alias: dict[str, MediaOutlet] = {}
    for o in outlets:
        dom = o.domain.lower().strip()
        by_domain[dom] = o
        by_alias[dom] = o
        by_alias[o.name.lower().strip()] = o
        if o.aliases_csv:
            for part in o.aliases_csv.split(","):
                alias = part.strip().lower()
                if alias:
                    by_alias[alias] = o
    return by_domain, by_alias


def resolve_outlet(
    url: str | None,
    publisher: str | None,
    by_domain: dict[str, MediaOutlet],
    by_alias: dict[str, MediaOutlet],
) -> MediaOutlet | None:
    """Resolve a publication URL or publisher name to a known `MediaOutlet`."""
    dom = extract_domain(url)
    if dom:
        if dom in by_domain:
            return by_domain[dom]
        # Subdomain fallback (e.g. wiadomosci.onet.pl -> onet.pl)
        parts = dom.split(".")
        for i in range(1, max(1, len(parts) - 1)):
            parent = ".".join(parts[i:])
            if parent in by_domain:
                return by_domain[parent]
    if publisher:
        pub_key = publisher.strip().lower()
        if pub_key in by_alias:
            return by_alias[pub_key]
        if pub_key in by_domain:
            return by_domain[pub_key]
    return None


def is_outlet_hidden_from_ui(outlet: MediaOutlet | None) -> bool:
    """Return True when publications from `outlet` should be stored/processed but hidden from UI.

    `outlet.is_visible` is the single authoritative boolean (`True` => visible, `False` => hidden).
    Unregistered/unknown outlets default to hidden.
    """
    if outlet is None:
        return True
    return not bool(outlet.is_visible)


def spectrum_bucket(leaning: str | None) -> str | None:
    """Map fine-grained leaning into 3 macro buckets ('left', 'center', 'right')."""
    if not leaning:
        return None
    val = leaning.lower()
    if val in {"left", "center_left"}:
        return "left"
    if val == "center":
        return "center"
    if val in {"right", "center_right"}:
        return "right"
    return None


async def seed_default_media_outlets(session: AsyncSession) -> dict[str, int]:
    """Idempotently seed starter media outlets without overwriting moderator edits."""
    now = datetime.now(UTC).replace(tzinfo=None)
    existing = {o.domain: o for o in (await session.exec(select(MediaOutlet))).all()}
    inserted = 0
    updated = 0
    preserved_verified = 0

    for seed in STARTER_MEDIA_OUTLETS:
        cur = existing.get(seed.domain)
        aliases_csv = ",".join(seed.aliases) if seed.aliases else None
        if cur is None:
            session.add(
                MediaOutlet(
                    domain=seed.domain,
                    name=seed.name,
                    aliases_csv=aliases_csv,
                    country_code=seed.country_code,
                    political_leaning=seed.leaning,
                    leaning_score=seed.leaning_score,
                    reliability_tier=seed.tier,
                    reliability_score=seed.reliability_score,
                    is_state_media=seed.is_state_media,
                    is_visible=True,
                    is_filtered_out=False,
                    human_verified=False,
                    notes=seed.notes or None,
                    updated_at=now,
                )
            )
            inserted += 1
        elif cur.human_verified:
            preserved_verified += 1
        else:
            cur.name = seed.name
            cur.aliases_csv = aliases_csv
            cur.country_code = seed.country_code
            cur.political_leaning = seed.leaning
            cur.leaning_score = seed.leaning_score
            cur.reliability_tier = seed.tier
            cur.reliability_score = seed.reliability_score
            cur.is_state_media = seed.is_state_media
            if seed.notes:
                cur.notes = seed.notes
            cur.updated_at = now
            session.add(cur)
            updated += 1

    await session.commit()
    return {
        "inserted": inserted,
        "updated": updated,
        "preserved_verified": preserved_verified,
        "total_registry": len(existing) + inserted,
    }


async def sync_discovered_media_outlets(
    session: AsyncSession,
    *,
    batch_size: int = 3000,
) -> dict[str, int]:
    """Discover unrated publication domains into `media_outlet` (filtered out by default) & refresh counts."""
    now = datetime.now(UTC).replace(tzinfo=None)
    outlets = list((await session.exec(select(MediaOutlet))).all())
    by_domain, by_alias = build_outlet_lookup(outlets)

    counts_by_domain: dict[str, int] = {o.domain: 0 for o in outlets}
    discovered_names: dict[str, str] = {}
    last_id = None

    while True:
        stmt = select(
            col(Entity.id),
            col(Entity.url),
            col(Entity.publisher),
        ).where(col(Entity.type) == EntityType.publication)
        if last_id is not None:
            stmt = stmt.where(col(Entity.id) > last_id)
        stmt = stmt.order_by(col(Entity.id).asc()).limit(batch_size)
        chunk = list((await session.exec(stmt)).all())
        if not chunk:
            break
        last_id = chunk[-1][0]

        for _pid, url, publisher in chunk:
            matched = resolve_outlet(url, publisher, by_domain, by_alias)
            if matched is not None:
                counts_by_domain[matched.domain] = (
                    counts_by_domain.get(matched.domain, 0) + 1
                )
                continue
            dom = extract_domain(url) or extract_domain(publisher)
            if not dom or "." not in dom or len(dom) > 155:
                continue
            counts_by_domain[dom] = counts_by_domain.get(dom, 0) + 1
            if dom not in discovered_names:
                pub_label = (publisher or "").strip()
                if (
                    pub_label
                    and pub_label.lower() not in {"rss_feed", "gdelt", "news"}
                    and len(pub_label) <= 120
                ):
                    discovered_names[dom] = pub_label
                else:
                    discovered_names[dom] = dom

        if len(chunk) < batch_size:
            break

    existing_map = {o.domain: o for o in outlets}
    discovered_inserted = 0
    counts_updated = 0

    for dom, cnt in counts_by_domain.items():
        cur = existing_map.get(dom)
        if cur is not None:
            if cur.publication_count != cnt:
                cur.publication_count = cnt
                session.add(cur)
                counts_updated += 1
        elif cnt > 0:
            session.add(
                MediaOutlet(
                    domain=dom,
                    name=discovered_names.get(dom, dom),
                    political_leaning=PoliticalLeaning.UNKNOWN,
                    leaning_score=0.0,
                    reliability_tier=ReliabilityTier.UNRATED,
                    reliability_score=0.5,
                    is_state_media=False,
                    is_visible=False,
                    is_filtered_out=True,
                    publication_count=cnt,
                    human_verified=False,
                    updated_at=now,
                )
            )
            discovered_inserted += 1

    await session.commit()
    return {
        "discovered_unrated_outlets": discovered_inserted,
        "outlet_counts_updated": counts_updated,
    }


async def apply_media_ratings_to_publications(
    session: AsyncSession,
    *,
    batch_size: int = 2000,
    sync_discovered: bool = True,
) -> dict[str, int]:
    """Tag `publication` entities with `media_leaning`, `media_reliability`, & `media_hidden`."""
    outlets = list((await session.exec(select(MediaOutlet))).all())
    if not outlets:
        await seed_default_media_outlets(session)
    if sync_discovered:
        await sync_discovered_media_outlets(session)
    outlets = list((await session.exec(select(MediaOutlet))).all())
    by_domain, by_alias = build_outlet_lookup(outlets)
    for outlet_row in outlets:
        session.expunge(outlet_row)

    scanned = 0
    matched = 0
    updated = 0
    hidden_count = 0
    visible_count = 0
    last_id = None
    dialect_name = session.get_bind().dialect.name
    use_pg_bulk = dialect_name in {"cockroachdb", "postgresql"}

    while True:
        if use_pg_bulk:
            stmt = sa_select(
                col(Entity.id),
                col(Entity.url),
                col(Entity.publisher),
                col(Entity.media_leaning),
                col(Entity.media_reliability),
                col(Entity.media_hidden),
            ).where(col(Entity.type) == EntityType.publication)
            if last_id is not None:
                stmt = stmt.where(col(Entity.id) > last_id)
            stmt = stmt.order_by(col(Entity.id).asc()).limit(batch_size)
            raw_chunk = list((await session.execute(stmt)).all())
            if not raw_chunk:
                break
            last_id = raw_chunk[-1][0]
            scanned += len(raw_chunk)

            upd_ids: list[str] = []
            upd_lean: list[str | None] = []
            upd_rel: list[float | None] = []
            upd_hid: list[bool] = []
            for pid, url, publisher, cur_lean, cur_rel, cur_hid in raw_chunk:
                outlet = resolve_outlet(url, publisher, by_domain, by_alias)
                hidden = is_outlet_hidden_from_ui(outlet)
                if hidden:
                    hidden_count += 1
                else:
                    visible_count += 1
                tier_str = (
                    str(
                        getattr(
                            outlet.reliability_tier, "value", outlet.reliability_tier
                        )
                    )
                    if outlet is not None
                    else ReliabilityTier.UNRATED.value
                )
                if outlet is not None and tier_str != ReliabilityTier.UNRATED.value:
                    matched += 1
                    leaning_str: str | None = str(
                        getattr(
                            outlet.political_leaning, "value", outlet.political_leaning
                        )
                    )
                    rel_val: float | None = round(float(outlet.reliability_score), 3)
                else:
                    leaning_str = None
                    rel_val = None
                if (
                    cur_lean != leaning_str
                    or cur_rel != rel_val
                    or bool(cur_hid) != hidden
                ):
                    upd_ids.append(str(pid))
                    upd_lean.append(leaning_str)
                    upd_rel.append(rel_val)
                    upd_hid.append(hidden)
            for off in range(0, len(upd_ids), 500):
                sl = slice(off, off + 500)
                await session.execute(
                    text(
                        """
                        UPDATE entity AS e
                        SET media_leaning = u.leaning,
                            media_reliability = u.rel,
                            media_hidden = u.hidden
                        FROM unnest(
                            CAST(:ids AS uuid[]),
                            CAST(:leanings AS text[]),
                            CAST(:rels AS float8[]),
                            CAST(:hiddens AS bool[])
                        ) AS u(id, leaning, rel, hidden)
                        WHERE e.id = u.id
                        """
                    ),
                    {
                        "ids": upd_ids[sl],
                        "leanings": upd_lean[sl],
                        "rels": upd_rel[sl],
                        "hiddens": upd_hid[sl],
                    },
                )
            if upd_ids:
                await session.commit()
                updated += len(upd_ids)
            if len(raw_chunk) < batch_size:
                break
            continue

        stmt_orm = select(Entity).where(col(Entity.type) == EntityType.publication)
        if last_id is not None:
            stmt_orm = stmt_orm.where(col(Entity.id) > last_id)
        stmt_orm = stmt_orm.order_by(col(Entity.id).asc()).limit(batch_size)
        chunk = list((await session.exec(stmt_orm)).all())
        if not chunk:
            break
        last_id = chunk[-1].id
        scanned += len(chunk)

        dirty = 0
        for pub in chunk:
            outlet = resolve_outlet(pub.url, pub.publisher, by_domain, by_alias)
            hidden = is_outlet_hidden_from_ui(outlet)
            if hidden:
                hidden_count += 1
            else:
                visible_count += 1

            tier_str = (
                str(getattr(outlet.reliability_tier, "value", outlet.reliability_tier))
                if outlet is not None
                else ReliabilityTier.UNRATED.value
            )
            if outlet is not None and tier_str != ReliabilityTier.UNRATED.value:
                matched += 1
                leaning_str = str(
                    getattr(outlet.political_leaning, "value", outlet.political_leaning)
                )
                rel_val = round(float(outlet.reliability_score), 3)
            else:
                leaning_str = None
                rel_val = None

            if (
                pub.media_leaning != leaning_str
                or pub.media_reliability != rel_val
                or pub.media_hidden != hidden
            ):
                pub.media_leaning = leaning_str
                pub.media_reliability = rel_val
                pub.media_hidden = hidden
                session.add(pub)
                updated += 1
                dirty += 1
        if dirty > 0:
            await session.commit()
        if len(chunk) < batch_size:
            break

    _logger.info(
        "Completed apply_media_ratings_to_publications (scanned=%d, matched=%d, updated=%d, visible=%d, hidden=%d)",
        scanned,
        matched,
        updated,
        visible_count,
        hidden_count,
    )
    return {
        "publications_scanned": scanned,
        "publications_matched": matched,
        "publications_updated": updated,
        "publications_visible": visible_count,
        "publications_hidden": hidden_count,
    }


async def propagate_single_outlet_to_publications(
    session: AsyncSession,
    outlet: MediaOutlet,
) -> int:
    """Immediately update `media_leaning`, `media_reliability`, & `media_hidden` for one domain's publications."""
    dom = outlet.domain.lower().strip()
    hidden = is_outlet_hidden_from_ui(outlet)
    tier_str = str(getattr(outlet.reliability_tier, "value", outlet.reliability_tier))
    if tier_str != ReliabilityTier.UNRATED.value:
        leaning_str: str | None = str(
            getattr(outlet.political_leaning, "value", outlet.political_leaning)
        )
        rel_val: float | None = round(float(outlet.reliability_score), 3)
    else:
        leaning_str = None
        rel_val = None

    # Match by URL host pattern or exact publisher name (case-insensitive)
    url_pattern = f"%{dom}%"
    pubs = list(
        (
            await session.exec(
                select(Entity)
                .where(
                    (col(Entity.type) == EntityType.publication)
                    & (
                        col(Entity.url).ilike(url_pattern)
                        | col(Entity.publisher).ilike(outlet.name)
                        | col(Entity.publisher).ilike(dom)
                    )
                )
                .limit(5000)
            )
        ).all()
    )
    by_domain, by_alias = build_outlet_lookup([outlet])
    updated = 0
    for pub in pubs:
        if resolve_outlet(pub.url, pub.publisher, by_domain, by_alias) is None:
            continue
        if (
            pub.media_leaning != leaning_str
            or pub.media_reliability != rel_val
            or pub.media_hidden != hidden
        ):
            pub.media_leaning = leaning_str
            pub.media_reliability = rel_val
            pub.media_hidden = hidden
            session.add(pub)
            updated += 1
    if updated > 0:
        await session.commit()
    return updated
