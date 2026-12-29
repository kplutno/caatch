"""Wikipedia & Wikidata Bio Enrichment Pipeline for entities lacking real descriptions.

Replaces placeholder/missing descriptions (such as GDELT's old
"Public figure mentioned in ... coverage" text) with real encyclopedic biographies
fetched in batched MediaWiki Action API calls (20 titles per request), and attaches
clickable Wikipedia provenance links (`source_reference`).
"""

import asyncio
import re
import time
import uuid
from dataclasses import dataclass
from datetime import UTC, datetime
from typing import Any
from urllib.parse import quote

import httpx
from sqlalchemy import or_
from sqlmodel import col, select
from sqlmodel.ext.asyncio.session import AsyncSession

from app.models.connection import Connection, ConnectionLabel
from app.models.entity import Entity, EntityType
from app.models.source import SourceReference
from app.services.weight_pipeline import run_link_weight_pipeline

WIKIPEDIA_API_URL = "https://en.wikipedia.org/w/api.php"
WIKIDATA_API_URL = "https://www.wikidata.org/w/api.php"
USER_AGENT = "CaatchBioEnricher/0.1 (https://github.com/caatch; contact@caatch.local)"
PLACEHOLDER_PREFIXES: tuple[str, ...] = (
    "Public figure mentioned in ",
    "Organization mentioned in ",
)
_WD_TIME_RE = re.compile(r"^[+-]?(\d{4})-(\d{2})-(\d{2})")
_ORG_CLAIM_PROPS: tuple[tuple[str, str], ...] = (
    ("P102", "Member of political party"),
    ("P463", "Member of"),
    ("P108", "Affiliated institution"),
)
_PLACE_CLAIM_PROPS: tuple[tuple[str, str], ...] = (
    ("P27", "Country of citizenship"),
    ("P19", "Place of birth"),
    ("P551", "Residence"),
)


@dataclass(frozen=True)
class BioMatch:
    title: str
    extract: str
    url: str
    revision_id: str | None
    wikidata_qid: str | None


@dataclass(frozen=True)
class EnrichmentStats:
    candidates_scanned: int
    enriched_count: int
    placeholders_cleared: int
    sources_added: int
    duration_ms: float
    relations_added: int = 0


def is_placeholder_description(desc: str | None) -> bool:
    if not desc or not desc.strip():
        return True
    return any(desc.startswith(prefix) for prefix in PLACEHOLDER_PREFIXES)


def _is_disambiguation(extract: str) -> bool:
    head = extract[:200].lower()
    return "may refer to:" in head or "can refer to:" in head


async def fetch_wikipedia_bios(
    names: list[str],
    *,
    http_client: httpx.AsyncClient | None = None,
    api_url: str = WIKIPEDIA_API_URL,
    batch_size: int = 20,
    concurrency: int = 4,
) -> dict[str, BioMatch]:
    """Batch-fetch introductory Wikipedia bios (20 titles/req) with redirect resolution."""
    unique_names = list(dict.fromkeys(n.strip() for n in names if n and n.strip()))
    if not unique_names:
        return {}

    owns_client = http_client is None
    client = http_client or httpx.AsyncClient(
        timeout=30.0,
        headers={"User-Agent": USER_AGENT},
        follow_redirects=True,
    )
    sem = asyncio.Semaphore(concurrency)

    async def _fetch_batch(batch: list[str]) -> dict[str, BioMatch]:
        async with sem:
            for attempt in range(3):
                try:
                    resp = await client.get(
                        api_url,
                        params={
                            "action": "query",
                            "format": "json",
                            "formatversion": "2",
                            "prop": "extracts|info|pageprops",
                            "exintro": "1",
                            "explaintext": "1",
                            "exsentences": "3",
                            "ppprop": "wikibase_item|disambiguation",
                            "redirects": "1",
                            "titles": "|".join(batch),
                        },
                    )
                    if resp.status_code == 429 or resp.status_code >= 500:
                        await asyncio.sleep(1.0 * (2**attempt))
                        continue
                    resp.raise_for_status()
                    payload = resp.json()
                    break
                except (httpx.HTTPError, httpx.TimeoutException):
                    if attempt == 2:
                        return {}
                    await asyncio.sleep(1.0 * (2**attempt))
            else:
                return {}

            query = payload.get("query", {})
            norm_map = {
                item["from"]: item["to"] for item in query.get("normalized", [])
            }
            redir_map = {
                item["from"]: item["to"] for item in query.get("redirects", [])
            }

            pages_by_title: dict[str, dict[str, object]] = {}
            for page in query.get("pages", []):
                if not isinstance(page, dict) or page.get("missing"):
                    continue
                props = page.get("pageprops")
                if isinstance(props, dict) and "disambiguation" in props:
                    continue
                extract = str(page.get("extract") or "").strip()
                if len(extract) < 25 or _is_disambiguation(extract):
                    continue
                title = str(page.get("title") or "").strip()
                if title:
                    pages_by_title[title] = page

            out: dict[str, BioMatch] = {}
            for requested in batch:
                resolved = norm_map.get(requested, requested)
                resolved = redir_map.get(resolved, resolved)
                page_data = pages_by_title.get(resolved) or pages_by_title.get(
                    requested
                )
                if not page_data:
                    continue
                title = str(page_data.get("title") or resolved)
                extract = str(page_data.get("extract") or "").strip()
                rev_raw = page_data.get("lastrevid")
                rev_id = str(rev_raw) if rev_raw is not None else None
                encoded = quote(title.replace(" ", "_"), safe="")
                url = (
                    f"https://en.wikipedia.org/w/index.php?title={encoded}&oldid={rev_id}"
                    if rev_id
                    else f"https://en.wikipedia.org/wiki/{encoded}"
                )
                props = page_data.get("pageprops")
                qid = (
                    str(props["wikibase_item"])
                    if isinstance(props, dict) and props.get("wikibase_item")
                    else None
                )
                out[requested] = BioMatch(
                    title=title,
                    extract=extract[:600],
                    url=url,
                    revision_id=rev_id,
                    wikidata_qid=qid,
                )
            return out

    try:
        batches = [
            unique_names[i : i + batch_size]
            for i in range(0, len(unique_names), batch_size)
        ]
        parts = await asyncio.gather(*(_fetch_batch(b) for b in batches))
        merged: dict[str, BioMatch] = {}
        for part in parts:
            merged.update(part)
        return merged
    finally:
        if owns_client:
            await client.aclose()


def _parse_wd_time(raw: str | None) -> datetime | None:
    if not raw or not isinstance(raw, str):
        return None
    m = _WD_TIME_RE.match(raw.strip())
    if not m:
        return None
    year, month, day = int(m.group(1)), max(1, int(m.group(2))), max(1, int(m.group(3)))
    if year < 100 or year > 2100:
        return None
    try:
        return datetime(year, min(12, month), min(28, day))
    except ValueError:
        return None


def _extract_wd_relation_claims(
    entity_data: dict[str, Any],
    prop_id: str,
) -> list[tuple[str, datetime | None, datetime | None]]:
    out: list[tuple[str, datetime | None, datetime | None]] = []
    seen: set[str] = set()
    for claim in entity_data.get("claims", {}).get(prop_id, []):
        if claim.get("rank") == "deprecated":
            continue
        snak = claim.get("mainsnak", {})
        if snak.get("snaktype") != "value":
            continue
        qid = snak.get("datavalue", {}).get("value", {}).get("id")
        if not isinstance(qid, str) or not qid.startswith("Q") or qid in seen:
            continue
        seen.add(qid)
        quals = claim.get("qualifiers", {})
        start_dt: datetime | None = None
        end_dt: datetime | None = None
        for q_snak in quals.get("P580", []):
            if q_snak.get("snaktype") == "value":
                start_dt = _parse_wd_time(
                    q_snak.get("datavalue", {}).get("value", {}).get("time")
                )
                if start_dt:
                    break
        for q_snak in quals.get("P582", []):
            if q_snak.get("snaktype") == "value":
                end_dt = _parse_wd_time(
                    q_snak.get("datavalue", {}).get("value", {}).get("time")
                )
                if end_dt:
                    break
        out.append((qid, start_dt, end_dt))
    return out


async def _fetch_wikidata_entities(
    qids: list[str],
    *,
    props: str,
    http_client: httpx.AsyncClient | None = None,
    api_url: str = WIKIDATA_API_URL,
) -> dict[str, dict[str, Any]]:
    unique = list(dict.fromkeys(q for q in qids if q and q.startswith("Q")))
    if not unique:
        return {}
    owns_client = http_client is None
    client = http_client or httpx.AsyncClient(
        timeout=30.0,
        headers={"User-Agent": USER_AGENT},
        follow_redirects=True,
    )
    sem = asyncio.Semaphore(4)

    async def _fetch_batch(batch: list[str]) -> dict[str, dict[str, Any]]:
        async with sem:
            for attempt in range(3):
                try:
                    resp = await client.get(
                        api_url,
                        params={
                            "action": "wbgetentities",
                            "format": "json",
                            "ids": "|".join(batch),
                            "props": props,
                            "languages": "en",
                            "redirects": "yes",
                        },
                    )
                    if resp.status_code == 429 or resp.status_code >= 500:
                        await asyncio.sleep(1.0 * (2**attempt))
                        continue
                    resp.raise_for_status()
                    data = resp.json()
                    return {
                        k: v
                        for k, v in data.get("entities", {}).items()
                        if isinstance(v, dict) and "missing" not in v
                    }
                except (httpx.HTTPError, httpx.TimeoutException):
                    if attempt == 2:
                        return {}
                    await asyncio.sleep(1.0 * (2**attempt))
            return {}

    try:
        batches = [unique[i : i + 50] for i in range(0, len(unique), 50)]
        parts = await asyncio.gather(*(_fetch_batch(b) for b in batches))
        merged: dict[str, dict[str, Any]] = {}
        for part in parts:
            merged.update(part)
        return merged
    finally:
        if owns_client:
            await client.aclose()


async def run_description_enrichment_pipeline(
    session: AsyncSession,
    *,
    entity_types: list[EntityType] | None = None,
    limit: int = 400,
    clear_unresolved_placeholders: bool = True,
    hydrate_relations: bool = True,
    http_client: httpx.AsyncClient | None = None,
) -> EnrichmentStats:
    """Enrich entities with Wikipedia bios and hydrate missing Wikidata org/place relations."""
    t0 = time.perf_counter()
    now_naive = datetime.now(UTC).replace(tzinfo=None)
    target_types = entity_types or [EntityType.person, EntityType.organization]

    filters = [
        col(Entity.description).is_(None),
        col(Entity.description) == "",
        col(Entity.description).startswith("Public figure mentioned in "),
        col(Entity.description).startswith("Organization mentioned in "),
    ]
    if hydrate_relations and EntityType.person in target_types:
        filters.append(col(Entity.external_id).startswith("gdelt_person:"))

    stmt = (
        select(Entity)
        .where(col(Entity.type).in_(target_types) & or_(*filters))
        .order_by(
            col(Entity.relevance_score).desc(), col(Entity.connection_count).desc()
        )
        .limit(limit)
    )
    candidates = list((await session.exec(stmt)).all())
    if not candidates:
        return EnrichmentStats(0, 0, 0, 0, 0.0, 0)

    # Extract names & close read-only transaction before external Wikipedia/Wikidata HTTP I/O
    # so CockroachDB never holds long-lived read timestamps across network calls.
    candidate_ids = [c.id for c in candidates]
    candidate_names = [c.name for c in candidates]
    person_names = {
        c.name
        for c in candidates
        if str(getattr(c.type, "value", c.type)) == EntityType.person.value
    }
    await session.commit()

    bios = await fetch_wikipedia_bios(candidate_names, http_client=http_client)

    # Phase 2 (External HTTP only): fetch Wikidata org/place claims for resolved people
    wd_person_claims: dict[str, dict[str, Any]] = {}
    wd_neighbor_meta: dict[str, dict[str, Any]] = {}
    if hydrate_relations:
        person_qids = [
            match.wikidata_qid
            for name, match in bios.items()
            if name in person_names and match.wikidata_qid
        ]
        if person_qids:
            wd_person_claims = await _fetch_wikidata_entities(
                person_qids, props="claims", http_client=http_client
            )
            neighbor_qids: list[str] = []
            for p_data in wd_person_claims.values():
                for prop_id, _ in (*_ORG_CLAIM_PROPS, *_PLACE_CLAIM_PROPS):
                    for target_qid, _, _ in _extract_wd_relation_claims(
                        p_data, prop_id
                    ):
                        neighbor_qids.append(target_qid)
            if neighbor_qids:
                wd_neighbor_meta = await _fetch_wikidata_entities(
                    neighbor_qids, props="labels|descriptions", http_client=http_client
                )

    fresh_candidates = list(
        (
            await session.exec(select(Entity).where(col(Entity.id).in_(candidate_ids)))
        ).all()
    )
    existing_sources = {
        (s.target_id, s.source_name)
        for s in (
            await session.exec(
                select(SourceReference).where(
                    col(SourceReference.target_id).in_(candidate_ids)
                )
            )
        ).all()
    }

    # Preload existing QIDs & org/place entities by external_id or lowercase name
    all_target_qids = list(
        {
            *(m.wikidata_qid for m in bios.values() if m.wikidata_qid),
            *wd_neighbor_meta.keys(),
        }
    )
    existing_by_qid: dict[str, Entity] = {}
    if all_target_qids:
        for existing_ent in (
            await session.exec(
                select(Entity).where(col(Entity.external_id).in_(all_target_qids))
            )
        ).all():
            if existing_ent.external_id:
                existing_by_qid[existing_ent.external_id] = existing_ent

    existing_conns: set[tuple[uuid.UUID, uuid.UUID, str]] = {
        (
            c.source_id,
            c.target_id,
            str(getattr(c.label, "value", c.label)),
        )
        for c in (
            await session.exec(
                select(Connection).where(col(Connection.source_id).in_(candidate_ids))
            )
        ).all()
    }

    enriched = 0
    cleared = 0
    sources_added = 0
    relations_added = 0
    new_entities_added = 0
    pending_conns: list[Connection] = []
    pending_sources: list[SourceReference] = []
    touched_ids: set[uuid.UUID] = set()

    for ent in fresh_candidates:
        match = bios.get(ent.name)
        etype_val = str(getattr(ent.type, "value", ent.type))
        if match is not None:
            if is_placeholder_description(ent.description):
                ent.description = match.extract
                enriched += 1
            if (
                match.wikidata_qid
                and (not ent.external_id or ent.external_id.startswith("gdelt_"))
                and match.wikidata_qid not in existing_by_qid
            ):
                ent.external_id = match.wikidata_qid
                existing_by_qid[match.wikidata_qid] = ent
            session.add(ent)

            if (ent.id, "wikipedia") not in existing_sources:
                src_id = uuid.uuid5(
                    uuid.NAMESPACE_URL, f"wikipedia:{ent.id}:{match.url}"
                )
                pending_sources.append(
                    SourceReference(
                        id=src_id,
                        target_type=etype_val,
                        target_id=ent.id,
                        source_name="wikipedia",
                        external_id=match.title,
                        url=match.url,
                        title=f"Wikipedia: {match.title}",
                        revision_id=match.revision_id,
                        fetched_at=now_naive,
                    )
                )
                existing_sources.add((ent.id, "wikipedia"))
                sources_added += 1

            # Hydrate Wikidata orgs, places, and birth/death dates for people
            if (
                hydrate_relations
                and etype_val == EntityType.person.value
                and match.wikidata_qid
                and match.wikidata_qid in wd_person_claims
            ):
                p_claims = wd_person_claims[match.wikidata_qid]
                if ent.occurred_at is None:
                    for c_b in p_claims.get("claims", {}).get("P569", []):
                        bt = _parse_wd_time(
                            c_b.get("mainsnak", {})
                            .get("datavalue", {})
                            .get("value", {})
                            .get("time")
                        )
                        if bt is not None:
                            ent.occurred_at = bt
                            session.add(ent)
                            break
                if ent.ended_at is None:
                    for c_d in p_claims.get("claims", {}).get("P570", []):
                        dt = _parse_wd_time(
                            c_d.get("mainsnak", {})
                            .get("datavalue", {})
                            .get("value", {})
                            .get("time")
                        )
                        if dt is not None:
                            ent.ended_at = dt
                            session.add(ent)
                            break

                rel_specs: list[tuple[str, str, EntityType, ConnectionLabel]] = [
                    *(
                        (pid, desc, EntityType.organization, ConnectionLabel.MEMBER_OF)
                        for pid, desc in _ORG_CLAIM_PROPS
                    ),
                    *(
                        (pid, desc, EntityType.place, ConnectionLabel.LOCATED_IN)
                        for pid, desc in _PLACE_CLAIM_PROPS
                    ),
                ]
                for prop_id, rel_desc, target_etype, conn_label in rel_specs:
                    for target_qid, start_dt, end_dt in _extract_wd_relation_claims(
                        p_claims, prop_id
                    ):
                        target_ent = existing_by_qid.get(target_qid)
                        if target_ent is None:
                            meta = wd_neighbor_meta.get(target_qid)
                            if not meta:
                                continue
                            lbl = (
                                meta.get("labels", {})
                                .get("en", {})
                                .get("value", "")
                                .strip()
                            )
                            if not lbl:
                                continue
                            desc = (
                                meta.get("descriptions", {})
                                .get("en", {})
                                .get("value", "")
                                .strip()
                                or None
                            )
                            target_ent = Entity(
                                id=uuid.uuid5(
                                    uuid.NAMESPACE_URL, f"wikidata:{target_qid}"
                                ),
                                type=target_etype,
                                external_id=target_qid,
                                name=lbl,
                                description=desc,
                                ingested_at=now_naive,
                                origin="ingested",
                            )
                            session.add(target_ent)
                            existing_by_qid[target_qid] = target_ent
                            new_entities_added += 1

                        if (
                            str(getattr(target_ent.type, "value", target_ent.type))
                            != target_etype.value
                        ):
                            continue
                        edge_key = (ent.id, target_ent.id, conn_label.value)
                        if edge_key in existing_conns or ent.id == target_ent.id:
                            continue
                        existing_conns.add(edge_key)
                        conn_id = uuid.uuid5(
                            uuid.NAMESPACE_URL,
                            f"{ent.id}:{target_ent.id}:{conn_label.value}:{start_dt}:{end_dt}",
                        )
                        pending_conns.append(
                            Connection(
                                id=conn_id,
                                source_id=ent.id,
                                target_id=target_ent.id,
                                source_type=str(getattr(ent.type, "value", ent.type)),
                                target_type=target_etype.value,
                                effective_at=(
                                    end_dt
                                    or start_dt
                                    or target_ent.ended_at
                                    or target_ent.occurred_at
                                    or ent.occurred_at
                                ),
                                label=conn_label,
                                description=rel_desc,
                                start_time=(
                                    start_dt
                                    if conn_label == ConnectionLabel.MEMBER_OF
                                    else None
                                ),
                                end_time=(
                                    end_dt
                                    if conn_label == ConnectionLabel.MEMBER_OF
                                    else None
                                ),
                                origin="ingested",
                            )
                        )
                        relations_added += 1
                        touched_ids.add(ent.id)
                        touched_ids.add(target_ent.id)
        elif (
            clear_unresolved_placeholders
            and ent.description
            and any(ent.description.startswith(p) for p in PLACEHOLDER_PREFIXES)
        ):
            ent.description = None
            session.add(ent)
            cleared += 1

    # Flush new target entities before adding connections (FK order)
    if new_entities_added > 0:
        await session.flush()
    for conn_obj in pending_conns:
        session.add(conn_obj)
    for src_obj in pending_sources:
        session.add(src_obj)

    await session.commit()
    if touched_ids:
        await run_link_weight_pipeline(
            session, entity_ids=list(touched_ids), commit=True
        )

    duration_ms = round((time.perf_counter() - t0) * 1000.0, 2)
    return EnrichmentStats(
        candidates_scanned=len(candidates),
        enriched_count=enriched,
        placeholders_cleared=cleared,
        sources_added=sources_added,
        duration_ms=duration_ms,
        relations_added=relations_added,
    )
