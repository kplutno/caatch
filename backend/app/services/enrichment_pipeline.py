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
_EXTRACT_BORN_YEAR_RE = re.compile(
    r"\bborn\b[^.;\)]{0,45}?\b(1[789]\d{2}|20[0-2]\d)\b", re.IGNORECASE
)
_NON_HUMAN_EXTRACT_RE = re.compile(
    r"\b(?:is|was|are|were)\s+(?:a|an|the)\s+(?:[a-z0-9,\-\s]{0,45}?\s+)?"
    r"(?:country|sovereign state|federal republic|republic|nation|city|capital city|"
    r"town|village|municipality|commune|county|state|province|region|island|"
    r"archipelago|river|lake|sea|ocean|canal|mountain|castle|abbey|monastery|"
    r"building|stadium|airport|climate phenomenon|weather phenomenon|"
    r"company|corporation|venture capital firm|investment firm|accounting network|"
    r"research laboratory|research institution|cancer treatment|organization|"
    r"organisation|political party|upper house|lower house|legislature|parliament|"
    r"newspaper|magazine|television series|television network|television channel|"
    r"news agency|media franchise|airline|microarchitecture|nameplate|vehicle|"
    r"automobile|cheese|food|dish|drink|brand|product|software|video game|"
    r"sports team|football club|military|treaty)"
    r"(?:\s+(?:in|of|that|which|located|situated|based|headquartered|with|for|from|"
    r"on|at|to|by|owned|developed|produced|created|published|founded|established|"
    r"consisting|comprising|bordering|primarily|mainly|originally|formerly|used|"
    r"appearing|composed|representing)|[,.;:\(\u2014\u2013\-]|$)",
    re.IGNORECASE,
)
_FICTIONAL_WIKIDATA_P31_QIDS: frozenset[str] = frozenset(
    {
        "Q95074",  # fictional character
        "Q15632617",  # fictional human
        "Q1114461",  # comics character
        "Q15773317",  # television character
        "Q15773347",  # film character
        "Q3658341",  # literary character
        "Q1569167",  # video game character
        "Q80447738",  # anime character
        "Q87576284",  # manga character
        "Q188784",  # superhero
        "Q15711870",  # animated character
        "Q13002315",  # theatrical character
        "Q15831596",  # novel character
        "Q4271324",  # mythical character
        "Q21070568",  # human who may be fictional
        "Q30061417",  # legendary figure
        "Q24334685",  # folklore character
    }
)
_FICTIONAL_EXTRACT_RE = re.compile(
    r"\b(?:is|was|are)\s+(?:a|an|the)\s+(?:[a-z0-9,\-\s]{0,45}?\s+)?"
    r"(?:fictional character|fictional human|fictional person|fictional detective|"
    r"fictional wizard|fictional secret agent|fictional spy|fictional superhero|"
    r"superhero|supervillain|comic book character|comics character|cartoon character|"
    r"animated character|video game character|literary character|legendary figure|"
    r"folklore figure|folkloric figure|folklore character|mythological figure|"
    r"mythological character|titular protagonist|title character|"
    r"protagonist of|protagonist in|main character|supporting character|"
    r"recurring character|antagonist in|antagonist of|"
    r"character in|character from|character appearing|character created by|"
    r"alias of several supervillains|series of [a-z\s]{0,25}fantasy novels)\b",
    re.IGNORECASE,
)
_HUMAN_BIO_MARKER_RE = re.compile(
    r"\b(?:born\b|died\b|\d{4}\s*[\u2013\u2014\-]\s*\d{4}|"
    r"(?:is|was)\s+(?:a|an)\s+[a-z\-\s]{0,40}"
    r"(?:politician|diplomat|lawyer|attorney|judge|jurist|prosecutor|"
    r"businessman|businesswoman|executive|entrepreneur|journalist|reporter|"
    r"author|writer|novelist|poet|screenwriter|filmmaker|director|producer|"
    r"actor|actress|singer|songwriter|musician|composer|comedian|host|presenter|"
    r"designer|athlete|footballer|player|coach|scientist|professor|scholar|"
    r"historian|economist|philosopher|physician|surgeon|doctor|engineer|"
    r"architect|painter|sculptor|chef|model|general|admiral|officer|soldier|"
    r"pilot|astronaut|activist|philanthropist|cleric|priest|bishop|archbishop|"
    r"cardinal|pope|monarch|king|queen|prince|princess|emperor|president|"
    r"prime minister|minister|senator|governor|mayor|legislator|representative))\b",
    re.IGNORECASE,
)


def is_non_human_description(extract: str | None) -> bool:
    """Return True if a Wikipedia lead extract clearly describes a non-human entity."""
    if not extract:
        return False
    head = extract[:420]
    if _HUMAN_BIO_MARKER_RE.search(head) or is_fictional_person_description(head):
        return False
    return bool(_NON_HUMAN_EXTRACT_RE.search(head))


def is_fictional_person_description(extract: str | None) -> bool:
    """Return True if a Wikipedia lead extract describes a fictional/legendary character."""
    if not extract:
        return False
    head = extract[:360]
    if _HUMAN_BIO_MARKER_RE.search(head):
        return False
    return bool(_FICTIONAL_EXTRACT_RE.search(head))


def _extract_p31_qids(entity_data: dict[str, Any] | None) -> set[str]:
    if not entity_data:
        return set()
    qids: set[str] = set()
    for claim in entity_data.get("claims", {}).get("P31", []):
        if claim.get("rank") == "deprecated":
            continue
        snak = claim.get("mainsnak", {})
        if snak.get("snaktype") != "value":
            continue
        qid = snak.get("datavalue", {}).get("value", {}).get("id")
        if isinstance(qid, str) and qid.startswith("Q"):
            qids.add(qid)
    return qids


def is_wikidata_fictional_person(entity_data: dict[str, Any] | None) -> bool:
    """Return True when Wikidata P31 (instance of) classifies the entity as fictional/legendary."""
    qids = _extract_p31_qids(entity_data)
    if not qids or "Q5" in qids:
        return False
    return bool(qids & _FICTIONAL_WIKIDATA_P31_QIDS)


def _is_wikidata_non_human(entity_data: dict[str, Any] | None) -> bool:
    """Return True when Wikidata P31 is present and excludes both Q5 (human) and fictional characters."""
    qids = _extract_p31_qids(entity_data)
    return bool(qids) and "Q5" not in qids and not (qids & _FICTIONAL_WIKIDATA_P31_QIDS)


def _has_birth_year_conflict(
    known_birth: datetime | None,
    *,
    extract: str,
    p_claims: dict[str, Any] | None,
) -> bool:
    """Reject wrong-homonym Wikipedia matches whose birth year conflicts by >2 years."""
    if known_birth is None:
        return False
    if p_claims:
        for c_b in p_claims.get("claims", {}).get("P569", []):
            bt = _parse_wd_time(
                c_b.get("mainsnak", {})
                .get("datavalue", {})
                .get("value", {})
                .get("time")
            )
            if bt is not None:
                return abs(bt.year - known_birth.year) > 2
    m = _EXTRACT_BORN_YEAR_RE.search(extract[:300])
    if m:
        return abs(int(m.group(1)) - known_birth.year) > 2
    return False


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
        if match is not None and etype_val == EntityType.person.value:
            p_claims_check = (
                wd_person_claims.get(match.wikidata_qid) if match.wikidata_qid else None
            )
            matched_fictional = is_wikidata_fictional_person(
                p_claims_check
            ) or is_fictional_person_description(match.extract)
            if matched_fictional:
                ent.is_fictional = True
            # Guard 1: Reject non-human Wikipedia/Wikidata matches (e.g. "Estados Unidos" -> Q30 country)
            # Guard 2: Reject wrong-homonym matches whose birth year conflicts with known DOB
            elif (
                _is_wikidata_non_human(p_claims_check)
                or is_non_human_description(match.extract)
                or _has_birth_year_conflict(
                    ent.occurred_at,
                    extract=match.extract,
                    p_claims=p_claims_check,
                )
            ):
                match = None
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
