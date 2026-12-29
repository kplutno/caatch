"""Comprehensive Automated Data Quality Evaluation & Golden-Link Verification Pipeline.

Executes 12 weighted SQL-native quality checks across four dimensions
(Accuracy, Integrity, Completeness, Provenance/Freshness) to verify that:
- Obvious real-world political figures & expected links exist (`golden_links`)
- All connections obey `ALLOWED_CONNECTIONS` with zero self-loops
- Person NER hygiene is clean (no cities, leading articles, digits, or stutters)
- Descriptions are real biographies rather than GDELT placeholders
- Regional scopes (World, Europe, US, Poland) and Top-50 people have rich graph context
- Publication creation dates remain cleanly separated from event occurrence dates
- Provenance links, link weights, duplicate rates, temporal intervals, and ingestion recency meet SLAs
"""

import re
import time
import unicodedata
import uuid
from collections.abc import Sequence
from dataclasses import asdict, dataclass, field
from datetime import UTC, datetime, timedelta
from typing import Any, Literal

from sqlalchemy import and_, case, func, or_
from sqlalchemy.orm import aliased
from sqlmodel import col, select
from sqlmodel.ext.asyncio.session import AsyncSession

from app.models.connection import ALLOWED_CONNECTIONS, Connection, ConnectionLabel
from app.models.entity import Entity, EntityType
from app.models.media import MediaOutlet
from app.models.resilience import EntityAlias
from app.models.source import SourceReference
from app.services.dedup_pipeline import _NON_PERSON_EXACT, is_junk_person_name
from app.services.geo_scopes import resolve_country_codes

CheckStatus = Literal["pass", "warn", "fail"]

_PLACEHOLDER_PREFIXES: tuple[str, ...] = (
    "Public figure mentioned in ",
    "Organization mentioned in ",
)


@dataclass(frozen=True)
class GoldenLinkExpectation:
    """An obvious real-world political link that the knowledge graph must preserve."""

    person_name: str
    expected_country_code: str | None
    label: ConnectionLabel
    counterpart_type: EntityType
    acceptable_counterparts: tuple[str, ...]
    rationale: str


GOLDEN_LINK_EXPECTATIONS: tuple[GoldenLinkExpectation, ...] = (
    GoldenLinkExpectation(
        person_name="Donald Tusk",
        expected_country_code="PL",
        label=ConnectionLabel.MEMBER_OF,
        counterpart_type=EntityType.organization,
        acceptable_counterparts=(
            "Civic Platform",
            "Civic Coalition",
            "Civic Coalition (Koalicja Obywatelska)",
            "Sejm of the Republic of Poland",
        ),
        rationale="Prime Minister of Poland & Civic Platform/Coalition leader",
    ),
    GoldenLinkExpectation(
        person_name="Donald Tusk",
        expected_country_code="PL",
        label=ConnectionLabel.LOCATED_IN,
        counterpart_type=EntityType.place,
        acceptable_counterparts=("Poland", "Warsaw", "Gdańsk"),
        rationale="Polish head of government",
    ),
    GoldenLinkExpectation(
        person_name="Jarosław Kaczyński",
        expected_country_code="PL",
        label=ConnectionLabel.MEMBER_OF,
        counterpart_type=EntityType.organization,
        acceptable_counterparts=(
            "Law and Justice",
            "Law and Justice (Prawo i Sprawiedliwość)",
            "Sejm of the Republic of Poland",
        ),
        rationale="Leader of Law and Justice (PiS) & Polish MP",
    ),
    GoldenLinkExpectation(
        person_name="Radosław Sikorski",
        expected_country_code="PL",
        label=ConnectionLabel.MEMBER_OF,
        counterpart_type=EntityType.organization,
        acceptable_counterparts=(
            "Civic Platform",
            "Civic Coalition",
            "Sejm of the Republic of Poland",
        ),
        rationale="Polish Foreign Minister & Civic Platform member",
    ),
    GoldenLinkExpectation(
        person_name="Andrzej Duda",
        expected_country_code="PL",
        label=ConnectionLabel.MEMBER_OF,
        counterpart_type=EntityType.organization,
        acceptable_counterparts=(
            "Law and Justice",
            "Chancellery of the President of the Republic of Poland",
        ),
        rationale="Polish political leader affiliated with Law and Justice",
    ),
    GoldenLinkExpectation(
        person_name="Karol Nawrocki",
        expected_country_code="PL",
        label=ConnectionLabel.LOCATED_IN,
        counterpart_type=EntityType.place,
        acceptable_counterparts=("Poland", "Warsaw", "Gdańsk", "Belweder"),
        rationale="Polish national political leader",
    ),
    GoldenLinkExpectation(
        person_name="Marco Rubio",
        expected_country_code="US",
        label=ConnectionLabel.MEMBER_OF,
        counterpart_type=EntityType.organization,
        acceptable_counterparts=(
            "Republican Party",
            "United States Department of State",
            "United States Senate",
        ),
        rationale="US Secretary of State / Republican Party",
    ),
    GoldenLinkExpectation(
        person_name="Marco Rubio",
        expected_country_code="US",
        label=ConnectionLabel.LOCATED_IN,
        counterpart_type=EntityType.place,
        acceptable_counterparts=("United States", "Washington, D.C.", "Miami"),
        rationale="US political figure",
    ),
    GoldenLinkExpectation(
        person_name="Donald Trump",
        expected_country_code="US",
        label=ConnectionLabel.MEMBER_OF,
        counterpart_type=EntityType.organization,
        acceptable_counterparts=("Republican Party", "The Trump Organization"),
        rationale="US President & Republican Party leader",
    ),
    GoldenLinkExpectation(
        person_name="Mark Rutte",
        expected_country_code="NL",
        label=ConnectionLabel.MEMBER_OF,
        counterpart_type=EntityType.organization,
        acceptable_counterparts=(
            "NATO",
            "People's Party for Freedom and Democracy",
        ),
        rationale="NATO Secretary General",
    ),
    GoldenLinkExpectation(
        person_name="Ursula von der Leyen",
        expected_country_code="DE",
        label=ConnectionLabel.MEMBER_OF,
        counterpart_type=EntityType.organization,
        acceptable_counterparts=(
            "European Commission",
            "Christian Democratic Union",
            "European Union Parliamentary Group in the German Bundestag",
        ),
        rationale="President of the European Commission & CDU politician",
    ),
    GoldenLinkExpectation(
        person_name="Friedrich Merz",
        expected_country_code="DE",
        label=ConnectionLabel.MEMBER_OF,
        counterpart_type=EntityType.organization,
        acceptable_counterparts=("Christian Democratic Union", "CDU"),
        rationale="German Chancellor / CDU leader",
    ),
    GoldenLinkExpectation(
        person_name="Emmanuel Macron",
        expected_country_code="FR",
        label=ConnectionLabel.MEMBER_OF,
        counterpart_type=EntityType.organization,
        acceptable_counterparts=("Renaissance", "La République En Marche"),
        rationale="President of France",
    ),
    GoldenLinkExpectation(
        person_name="Volodymyr Zelenskyy",
        expected_country_code="UA",
        label=ConnectionLabel.LOCATED_IN,
        counterpart_type=EntityType.place,
        acceptable_counterparts=("Ukraine", "Kyiv", "Mariinskyi Palace"),
        rationale="President of Ukraine",
    ),
)


@dataclass
class QualityCheckResult:
    """Outcome of a single automated data quality check."""

    name: str
    category: str
    status: CheckStatus
    weight: float
    score: float
    summary: str
    metrics: dict[str, Any] = field(default_factory=dict)
    sample_failures: list[str] = field(default_factory=list)


@dataclass
class QualityReport:
    """Full structured output of the Caatch data quality evaluation pipeline."""

    overall_status: CheckStatus
    overall_score: float
    evaluated_at: str
    duration_ms: float
    passed_checks: int
    warned_checks: int
    failed_checks: int
    graph_snapshot: dict[str, int]
    checks: list[QualityCheckResult]

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)


def _fold_name(text: str) -> str:
    folded = (
        unicodedata.normalize("NFKD", text).encode("ascii", "ignore").decode("ascii")
    )
    return re.sub(r"\s+", " ", folded.lower()).strip()


async def _collect_graph_snapshot(session: AsyncSession) -> dict[str, int]:
    type_rows = (
        await session.exec(
            select(col(Entity.type), func.count()).group_by(col(Entity.type))
        )
    ).all()
    snapshot: dict[str, int] = {
        "person": 0,
        "event": 0,
        "organization": 0,
        "place": 0,
        "publication": 0,
    }
    total_entities = 0
    for etype, cnt in type_rows:
        key = str(getattr(etype, "value", etype))
        snapshot[key] = int(cnt)
        total_entities += int(cnt)
    snapshot["total_entities"] = total_entities
    snapshot["total_connections"] = int(
        (await session.exec(select(func.count()).select_from(Connection))).one()
    )
    snapshot["total_sources"] = int(
        (await session.exec(select(func.count()).select_from(SourceReference))).one()
    )
    snapshot["total_aliases"] = int(
        (await session.exec(select(func.count()).select_from(EntityAlias))).one()
    )
    snapshot["total_media_outlets"] = int(
        (await session.exec(select(func.count()).select_from(MediaOutlet))).one()
    )
    return snapshot


async def _check_golden_links(
    session: AsyncSession,
    expectations: Sequence[GoldenLinkExpectation],
) -> QualityCheckResult:
    if not expectations:
        return QualityCheckResult(
            name="golden_links",
            category="accuracy",
            status="pass",
            weight=20.0,
            score=100.0,
            summary="No golden link expectations configured",
        )

    # Fetch candidate persons matching expected names (case-insensitive)
    target_names_lower = list({e.person_name.lower() for e in expectations})
    # Also fetch ascii-folded fallbacks (e.g. Jaroslaw Kaczynski vs Jarosław Kaczyński)
    target_names_folded = list({_fold_name(e.person_name) for e in expectations})
    lookup_names = list(set(target_names_lower) | set(target_names_folded))

    person_rows = (
        await session.exec(
            select(Entity).where(
                and_(
                    col(Entity.type) == EntityType.person,
                    func.lower(col(Entity.name)).in_(lookup_names),
                )
            )
        )
    ).all()

    persons_by_folded: dict[str, list[Entity]] = {}
    for p in person_rows:
        persons_by_folded.setdefault(_fold_name(p.name), []).append(p)

    matched_person_ids = [p.id for p in person_rows]
    # Fetch outgoing connections + counterpart entities for matched golden persons only
    edges_by_person: dict[uuid.UUID, list[tuple[str, str, str]]] = {}
    if matched_person_ids:
        dst_entity = aliased(Entity)
        edge_rows = (
            await session.exec(
                select(
                    col(Connection.source_id),
                    col(Connection.label),
                    col(dst_entity.type),
                    col(dst_entity.name),
                )
                .join(dst_entity, col(dst_entity.id) == col(Connection.target_id))
                .where(col(Connection.source_id).in_(matched_person_ids))
            )
        ).all()
        for row_src_id, row_lbl, row_dst_type, row_dst_name in edge_rows:
            edges_by_person.setdefault(row_src_id, []).append(
                (
                    str(getattr(row_lbl, "value", row_lbl)),
                    str(getattr(row_dst_type, "value", row_dst_type)),
                    str(row_dst_name),
                )
            )

    passed = 0
    failures: list[str] = []
    for exp in expectations:
        candidates = persons_by_folded.get(_fold_name(exp.person_name), [])
        if not candidates:
            failures.append(f"Missing entity: {exp.person_name}")
            continue
        acceptable_folded = {_fold_name(c) for c in exp.acceptable_counterparts}
        found = False
        for cand in candidates:
            for edge_lbl, edge_dst_type, edge_dst_name in edges_by_person.get(
                cand.id, []
            ):
                if (
                    edge_lbl != exp.label.value
                    or edge_dst_type != exp.counterpart_type.value
                ):
                    continue
                folded_dst = _fold_name(edge_dst_name)
                if any(
                    acc == folded_dst or acc in folded_dst for acc in acceptable_folded
                ):
                    found = True
                    break
            if found:
                break
        if found:
            passed += 1
        else:
            failures.append(
                f"{exp.person_name} missing {exp.label.value} -> "
                f"{exp.counterpart_type.value} in {list(exp.acceptable_counterparts[:3])}"
            )

    total = len(expectations)
    score = round((passed / total) * 100.0, 2)
    status: CheckStatus = (
        "pass" if score >= 90.0 else ("warn" if score >= 75.0 else "fail")
    )
    return QualityCheckResult(
        name="golden_links",
        category="accuracy",
        status=status,
        weight=20.0,
        score=score,
        summary=f"{passed}/{total} golden political entity links verified ({score:.1f}%)",
        metrics={"passed": passed, "total": total, "missing_count": len(failures)},
        sample_failures=failures[:15],
    )


async def _check_domain_schema_compliance(
    session: AsyncSession,
) -> QualityCheckResult:
    src_e = aliased(Entity)
    dst_e = aliased(Entity)
    grouped = (
        await session.exec(
            select(
                col(src_e.type),
                col(Connection.label),
                col(dst_e.type),
                func.count(),
            )
            .join(src_e, col(src_e.id) == col(Connection.source_id))
            .join(dst_e, col(dst_e.id) == col(Connection.target_id))
            .group_by(col(src_e.type), col(Connection.label), col(dst_e.type))
        )
    ).all()

    self_loops = int(
        (
            await session.exec(
                select(func.count())
                .select_from(Connection)
                .where(col(Connection.source_id) == col(Connection.target_id))
            )
        ).one()
    )

    total_edges = 0
    invalid_edges = 0
    violations: list[str] = []
    for stype_raw, lbl_raw, dtype_raw, cnt_raw in grouped:
        cnt = int(cnt_raw)
        total_edges += cnt
        stype = EntityType(str(getattr(stype_raw, "value", stype_raw)))
        dtype = EntityType(str(getattr(dtype_raw, "value", dtype_raw)))
        try:
            lbl = ConnectionLabel(str(getattr(lbl_raw, "value", lbl_raw)))
        except ValueError:
            invalid_edges += cnt
            violations.append(f"Unknown label {lbl_raw} ({cnt} edges)")
            continue
        allowed_targets = ALLOWED_CONNECTIONS.get(stype, {}).get(lbl, [])
        if dtype not in allowed_targets:
            invalid_edges += cnt
            violations.append(
                f"Disallowed ({stype.value} -[{lbl.value}]-> {dtype.value}): {cnt}"
            )

    if self_loops > 0:
        violations.append(f"Self-loop connections: {self_loops}")

    bad_total = invalid_edges + self_loops
    if total_edges == 0:
        score = 100.0
        status: CheckStatus = "pass"
    else:
        invalid_ratio = bad_total / total_edges
        score = round(max(0.0, (1.0 - invalid_ratio * 20.0) * 100.0), 2)
        status = "pass" if bad_total == 0 else "fail"

    return QualityCheckResult(
        name="domain_schema_compliance",
        category="integrity",
        status=status,
        weight=12.0,
        score=score,
        summary=(
            f"{total_edges:,} edges validated; {invalid_edges} schema violations, "
            f"{self_loops} self-loops"
        ),
        metrics={
            "total_edges": total_edges,
            "invalid_edges": invalid_edges,
            "self_loops": self_loops,
        },
        sample_failures=violations[:15],
    )


async def _check_ner_person_hygiene(session: AsyncSession) -> QualityCheckResult:
    total_persons = int(
        (
            await session.exec(
                select(func.count())
                .select_from(Entity)
                .where(col(Entity.type) == EntityType.person)
            )
        ).one()
    )
    if total_persons == 0:
        return QualityCheckResult(
            name="ner_person_hygiene",
            category="accuracy",
            status="warn",
            weight=10.0,
            score=50.0,
            summary="No person entities present in database",
        )

    # 1. Exact non-person place/institution matches in SQL
    non_person_rows = (
        await session.exec(
            select(col(Entity.name))
            .where(
                and_(
                    col(Entity.type) == EntityType.person,
                    func.lower(func.trim(col(Entity.name))).in_(
                        list(_NON_PERSON_EXACT)
                    ),
                )
            )
            .limit(50)
        )
    ).all()
    non_person_count = int(
        (
            await session.exec(
                select(func.count())
                .select_from(Entity)
                .where(
                    and_(
                        col(Entity.type) == EntityType.person,
                        func.lower(func.trim(col(Entity.name))).in_(
                            list(_NON_PERSON_EXACT)
                        ),
                    )
                )
            )
        ).one()
    )

    # 2. Leading-article junk persons (e.g. "A Christmas Carol", "The Guardian")
    leading_article_cond = and_(
        col(Entity.type) == EntityType.person,
        or_(
            func.lower(col(Entity.name)).like("a %"),
            func.lower(col(Entity.name)).like("an %"),
            func.lower(col(Entity.name)).like("the %"),
        ),
    )
    leading_article_count = int(
        (
            await session.exec(
                select(func.count()).select_from(Entity).where(leading_article_cond)
            )
        ).one()
    )
    leading_article_samples = list(
        (
            await session.exec(
                select(col(Entity.name)).where(leading_article_cond).limit(10)
            )
        ).all()
    )

    # 3. Inspect Top-200 highest-relevance people with full Python junk classifier
    top_people = (
        await session.exec(
            select(Entity)
            .where(col(Entity.type) == EntityType.person)
            .order_by(col(Entity.relevance_score).desc(), col(Entity.id).asc())
            .limit(200)
        )
    ).all()
    top_junk = [
        p.name
        for p in top_people
        if is_junk_person_name(p.name, p.external_id)
        or _fold_name(p.name) in _NON_PERSON_EXACT
    ]

    flagged_total = non_person_count + leading_article_count + len(top_junk)
    junk_rate = flagged_total / max(1, total_persons)
    score = round(
        max(0.0, 100.0 - (len(top_junk) * 10.0) - min(60.0, junk_rate * 2500.0)), 2
    )
    if len(top_junk) == 0 and junk_rate <= 0.005:
        status: CheckStatus = "pass"
    elif len(top_junk) <= 2 and junk_rate <= 0.02:
        status = "warn"
    else:
        status = "fail"

    samples = [
        *[f"non-person: {n}" for n in non_person_rows[:5]],
        *[f"leading-article: {n}" for n in leading_article_samples[:5]],
        *[f"top-200 junk: {n}" for n in top_junk[:5]],
    ]
    return QualityCheckResult(
        name="ner_person_hygiene",
        category="accuracy",
        status=status,
        weight=10.0,
        score=score,
        summary=(
            f"{non_person_count} non-person names, {leading_article_count} leading-article "
            f"artifacts, {len(top_junk)} junk entries in Top-200 people"
        ),
        metrics={
            "total_persons": total_persons,
            "non_person_count": non_person_count,
            "leading_article_count": leading_article_count,
            "top_200_junk_count": len(top_junk),
            "junk_rate": round(junk_rate, 5),
        },
        sample_failures=samples[:15],
    )


async def _check_description_quality(session: AsyncSession) -> QualityCheckResult:
    placeholder_cond = or_(
        *[col(Entity.description).like(f"{p}%") for p in _PLACEHOLDER_PREFIXES]
    )
    placeholder_count = int(
        (
            await session.exec(
                select(func.count()).select_from(Entity).where(placeholder_cond)
            )
        ).one()
    )
    placeholder_samples = list(
        (
            await session.exec(
                select(col(Entity.name)).where(placeholder_cond).limit(8)
            )
        ).all()
    )

    top_100 = (
        await session.exec(
            select(col(Entity.name), col(Entity.description))
            .where(col(Entity.type) == EntityType.person)
            .order_by(col(Entity.relevance_score).desc(), col(Entity.id).asc())
            .limit(100)
        )
    ).all()
    top_total = len(top_100)
    top_with_real_bio = 0
    missing_top_bios: list[str] = []
    for name, desc in top_100:
        clean_desc = (desc or "").strip()
        is_placeholder = any(clean_desc.startswith(p) for p in _PLACEHOLDER_PREFIXES)
        if len(clean_desc) >= 20 and not is_placeholder:
            top_with_real_bio += 1
        elif len(missing_top_bios) < 8:
            missing_top_bios.append(f"missing bio (top-100): {name}")

    bio_cov = (top_with_real_bio / top_total) if top_total > 0 else 1.0
    # Score blends Top-100 bio coverage (70%) and placeholder cleanliness (30%)
    placeholder_penalty = min(30.0, (placeholder_count / 100.0) * 1.5)
    score = round(max(0.0, bio_cov * 70.0 + (30.0 - placeholder_penalty)), 2)

    if bio_cov >= 0.85 and placeholder_count == 0:
        status: CheckStatus = "pass"
    elif bio_cov >= 0.65:
        status = "warn"
    else:
        status = "fail"

    return QualityCheckResult(
        name="description_quality",
        category="completeness",
        status=status,
        weight=10.0,
        score=score,
        summary=(
            f"Top-{top_total} people real-bio coverage {bio_cov * 100:.1f}%; "
            f"{placeholder_count:,} unresolved placeholder descriptions"
        ),
        metrics={
            "top_people_checked": top_total,
            "top_people_with_real_bio": top_with_real_bio,
            "top_people_bio_coverage": round(bio_cov, 4),
            "placeholder_count": placeholder_count,
        },
        sample_failures=[
            *[f"placeholder: {n}" for n in placeholder_samples[:5]],
            *missing_top_bios[:5],
        ],
    )


async def _check_regional_coverage(session: AsyncSession) -> QualityCheckResult:
    scopes_min = {
        "WORLD": 5,
        "EUROPE": 3,
        "US": 2,
        "POLAND": 2,
    }
    counts: dict[str, int] = {}
    failures: list[str] = []
    met = 0
    for scope_name, minimum in scopes_min.items():
        codes = resolve_country_codes(scope=scope_name)
        stmt = (
            select(func.count())
            .select_from(Entity)
            .where(col(Entity.type) == EntityType.person)
        )
        if codes is not None:
            stmt = stmt.where(col(Entity.country_code).in_(codes))
        cnt = int((await session.exec(stmt)).one())
        counts[scope_name] = cnt
        if cnt >= minimum:
            met += 1
        else:
            failures.append(f"Scope {scope_name} has {cnt} people (min {minimum})")

    score = round((met / len(scopes_min)) * 100.0, 2)
    status: CheckStatus = (
        "pass" if met == len(scopes_min) else ("warn" if met >= 3 else "fail")
    )
    return QualityCheckResult(
        name="regional_coverage",
        category="coverage",
        status=status,
        weight=8.0,
        score=score,
        summary=(
            f"People by scope — World: {counts['WORLD']:,}, Europe: {counts['EUROPE']:,}, "
            f"US: {counts['US']:,}, Poland: {counts['POLAND']:,}"
        ),
        metrics=counts,
        sample_failures=failures,
    )


async def _check_top_people_completeness(session: AsyncSession) -> QualityCheckResult:
    top_50 = (
        await session.exec(
            select(col(Entity.id), col(Entity.name))
            .where(col(Entity.type) == EntityType.person)
            .order_by(col(Entity.relevance_score).desc(), col(Entity.id).asc())
            .limit(50)
        )
    ).all()
    if not top_50:
        return QualityCheckResult(
            name="top_people_completeness",
            category="completeness",
            status="warn",
            weight=10.0,
            score=50.0,
            summary="No people found to evaluate graph completeness",
        )

    top_ids = [r[0] for r in top_50]
    names_by_id = {r[0]: str(r[1]) for r in top_50}

    # Counterpart types attached to top-50 people (both directions)
    cp_out = (
        await session.exec(
            select(col(Connection.source_id), col(Entity.type))
            .join(Entity, col(Entity.id) == col(Connection.target_id))
            .where(col(Connection.source_id).in_(top_ids))
            .distinct()
        )
    ).all()
    cp_in = (
        await session.exec(
            select(col(Connection.target_id), col(Entity.type))
            .join(Entity, col(Entity.id) == col(Connection.source_id))
            .where(col(Connection.target_id).in_(top_ids))
            .distinct()
        )
    ).all()
    types_by_person: dict[uuid.UUID, set[str]] = {pid: set() for pid in top_ids}
    for pid, ctype in (*cp_out, *cp_in):
        types_by_person.setdefault(pid, set()).add(str(getattr(ctype, "value", ctype)))

    wiki_rows = (
        await session.exec(
            select(col(SourceReference.target_id))
            .where(
                and_(
                    col(SourceReference.target_type) == "person",
                    col(SourceReference.target_id).in_(top_ids),
                    col(SourceReference.source_name) == "wikipedia",
                )
            )
            .distinct()
        )
    ).all()
    wiki_ids = set(wiki_rows)

    n = len(top_ids)
    with_events = sum(1 for pid in top_ids if "event" in types_by_person[pid])
    with_org_or_place = sum(
        1
        for pid in top_ids
        if ("organization" in types_by_person[pid] or "place" in types_by_person[pid])
    )
    with_wiki = len(wiki_ids)

    ev_pct = with_events / n
    ctx_pct = with_org_or_place / n
    wiki_pct = with_wiki / n
    score = round((ev_pct * 0.4 + ctx_pct * 0.35 + wiki_pct * 0.25) * 100.0, 2)
    status: CheckStatus = (
        "pass" if score >= 75.0 else ("warn" if score >= 55.0 else "fail")
    )

    gaps = [
        f"{names_by_id[pid]} missing org/place link"
        for pid in top_ids
        if "organization" not in types_by_person[pid]
        and "place" not in types_by_person[pid]
    ][:10]
    return QualityCheckResult(
        name="top_people_completeness",
        category="completeness",
        status=status,
        weight=10.0,
        score=score,
        summary=(
            f"Top-{n} people: {with_events}/{n} have events, "
            f"{with_org_or_place}/{n} have org/place links, "
            f"{with_wiki}/{n} have Wikipedia links"
        ),
        metrics={
            "evaluated": n,
            "with_events": with_events,
            "with_org_or_place": with_org_or_place,
            "with_wikipedia": with_wiki,
        },
        sample_failures=gaps,
    )


async def _check_publication_timestamp_separation(
    session: AsyncSession,
) -> QualityCheckResult:
    row = (
        await session.exec(
            select(
                func.count(),
                func.sum(case((col(Entity.occurred_at).is_not(None), 1), else_=0)),
                func.sum(case((col(Entity.published_at).is_not(None), 1), else_=0)),
            )
            .select_from(Entity)
            .where(col(Entity.type) == EntityType.publication)
        )
    ).one()
    total_pubs = int(row[0] or 0)
    with_occurred = int(row[1] or 0)
    with_published = int(row[2] or 0)

    if total_pubs == 0:
        return QualityCheckResult(
            name="publication_timestamp_separation",
            category="integrity",
            status="pass",
            weight=6.0,
            score=100.0,
            summary="No publication entities present",
            metrics={"total_publications": 0},
        )

    pub_cov = with_published / total_pubs
    score = round(max(0.0, pub_cov * 100.0 - (with_occurred / total_pubs) * 100.0), 2)
    if with_occurred == 0 and pub_cov >= 0.95:
        status: CheckStatus = "pass"
    elif with_occurred == 0 and pub_cov >= 0.75:
        status = "warn"
    else:
        status = "fail"

    failures: list[str] = []
    if with_occurred > 0:
        failures.append(
            f"{with_occurred} publications improperly set occurred_at instead of published_at"
        )
    if total_pubs - with_published > 0:
        failures.append(
            f"{total_pubs - with_published} publications missing published_at"
        )

    return QualityCheckResult(
        name="publication_timestamp_separation",
        category="integrity",
        status=status,
        weight=6.0,
        score=score,
        summary=(
            f"{with_published:,}/{total_pubs:,} publications have published_at "
            f"({pub_cov * 100:.1f}%); {with_occurred} leaked occurred_at"
        ),
        metrics={
            "total_publications": total_pubs,
            "with_published_at": with_published,
            "with_occurred_at": with_occurred,
        },
        sample_failures=failures,
    )


async def _check_provenance_coverage(session: AsyncSession) -> QualityCheckResult:
    # Exclude synthetic Storyline containers (their provenance is inherited via sub-events)
    total_entities = int(
        (
            await session.exec(
                select(func.count())
                .select_from(Entity)
                .where(col(Entity.is_parent_event) == False)
            )
        ).one()
    )
    if total_entities == 0:
        return QualityCheckResult(
            name="provenance_coverage",
            category="provenance",
            status="pass",
            weight=6.0,
            score=100.0,
            summary="No entities present",
        )

    sourced_entities = int(
        (
            await session.exec(
                select(func.count(func.distinct(col(SourceReference.target_id)))).where(
                    col(SourceReference.target_type) != "connection"
                )
            )
        ).one()
    )
    cov = min(1.0, sourced_entities / total_entities)
    score = round(cov * 100.0, 2)
    status: CheckStatus = "pass" if cov >= 0.85 else ("warn" if cov >= 0.60 else "fail")
    return QualityCheckResult(
        name="provenance_coverage",
        category="provenance",
        status=status,
        weight=6.0,
        score=score,
        summary=f"{sourced_entities:,}/{total_entities:,} entities backed by provenance sources ({cov * 100:.1f}%)",
        metrics={
            "total_entities": total_entities,
            "entities_with_sources": sourced_entities,
            "coverage": round(cov, 4),
        },
    )


async def _check_weight_freshness_consistency(
    session: AsyncSession,
    *,
    now: datetime,
) -> QualityCheckResult:
    stale_cutoff = now - timedelta(hours=48)
    row = (
        await session.exec(
            select(
                func.count(),
                func.sum(
                    case((col(Connection.weight_updated_at).is_not(None), 1), else_=0)
                ),
                func.sum(
                    case(
                        (col(Connection.weight_updated_at) >= stale_cutoff, 1), else_=0
                    )
                ),
                func.sum(
                    case(
                        (
                            or_(
                                col(Connection.weight) < 0.0,
                                col(Connection.freshness) < 0.0,
                                col(Connection.freshness) > 1.001,
                            ),
                            1,
                        ),
                        else_=0,
                    )
                ),
            ).select_from(Connection)
        )
    ).one()
    total = int(row[0] or 0)
    scored = int(row[1] or 0)
    fresh = int(row[2] or 0)
    out_of_range = int(row[3] or 0)

    if total == 0:
        return QualityCheckResult(
            name="weight_freshness_consistency",
            category="freshness",
            status="pass",
            weight=6.0,
            score=100.0,
            summary="No connections present",
        )

    scored_ratio = scored / total
    fresh_ratio = fresh / total
    score = round(
        max(
            0.0,
            (scored_ratio * 60.0 + fresh_ratio * 40.0) - (out_of_range / total) * 100.0,
        ),
        2,
    )
    if out_of_range == 0 and scored_ratio >= 0.95 and fresh_ratio >= 0.80:
        status: CheckStatus = "pass"
    elif out_of_range == 0 and scored_ratio >= 0.70:
        status = "warn"
    else:
        status = "fail"

    failures: list[str] = []
    if out_of_range > 0:
        failures.append(f"{out_of_range} links have out-of-range weight or freshness")
    if total - scored > 0:
        failures.append(
            f"{total - scored:,} links never scored (weight_updated_at NULL)"
        )

    return QualityCheckResult(
        name="weight_freshness_consistency",
        category="freshness",
        status=status,
        weight=6.0,
        score=score,
        summary=(
            f"{scored:,}/{total:,} links scored ({scored_ratio * 100:.1f}%), "
            f"{fresh:,} updated within 48h, {out_of_range} out-of-range"
        ),
        metrics={
            "total_links": total,
            "scored_links": scored,
            "fresh_48h_links": fresh,
            "out_of_range_links": out_of_range,
        },
        sample_failures=failures,
    )


async def _check_duplicate_rate(session: AsyncSession) -> QualityCheckResult:
    total_entities = int(
        (
            await session.exec(
                select(func.count())
                .select_from(Entity)
                .where(col(Entity.is_parent_event) == False)
            )
        ).one()
    )
    if total_entities == 0:
        return QualityCheckResult(
            name="duplicate_rate",
            category="integrity",
            status="pass",
            weight=5.0,
            score=100.0,
            summary="No entities present",
        )

    norm_name = func.lower(func.trim(col(Entity.name)))
    dup_groups = (
        await session.exec(
            select(
                col(Entity.type),
                norm_name.label("n"),
                func.count().label("cnt"),
            )
            .where(col(Entity.is_parent_event) == False)
            .group_by(col(Entity.type), norm_name)
            .having(func.count() > 1)
            .order_by(func.count().desc())
        )
    ).all()

    extra_duplicates = sum(int(r[2]) - 1 for r in dup_groups)
    dup_rate = extra_duplicates / total_entities
    score = round(max(0.0, 100.0 - dup_rate * 1500.0), 2)
    status: CheckStatus = (
        "pass" if dup_rate <= 0.01 else ("warn" if dup_rate <= 0.03 else "fail")
    )
    samples = [
        f"{getattr(r[0], 'value', r[0])}: '{r[1]}' ({int(r[2])}x)"
        for r in dup_groups[:10]
    ]
    return QualityCheckResult(
        name="duplicate_rate",
        category="integrity",
        status=status,
        weight=5.0,
        score=score,
        summary=(
            f"{len(dup_groups):,} exact-name duplicate groups ({extra_duplicates:,} extra "
            f"rows, {dup_rate * 100:.2f}% of {total_entities:,} entities)"
        ),
        metrics={
            "duplicate_groups": len(dup_groups),
            "extra_duplicate_rows": extra_duplicates,
            "duplicate_rate": round(dup_rate, 5),
        },
        sample_failures=samples,
    )


async def _check_temporal_validity(
    session: AsyncSession,
    *,
    now: datetime,
) -> QualityCheckResult:
    future_limit = now + timedelta(days=3)
    inv_entities = int(
        (
            await session.exec(
                select(func.count())
                .select_from(Entity)
                .where(
                    and_(
                        col(Entity.occurred_at).is_not(None),
                        col(Entity.ended_at).is_not(None),
                        col(Entity.ended_at) < col(Entity.occurred_at),
                    )
                )
            )
        ).one()
    )
    inv_conns = int(
        (
            await session.exec(
                select(func.count())
                .select_from(Connection)
                .where(
                    and_(
                        col(Connection.start_time).is_not(None),
                        col(Connection.end_time).is_not(None),
                        col(Connection.end_time) < col(Connection.start_time),
                    )
                )
            )
        ).one()
    )
    far_future_events = int(
        (
            await session.exec(
                select(func.count())
                .select_from(Entity)
                .where(
                    and_(
                        col(Entity.type) == EntityType.event,
                        col(Entity.occurred_at) > future_limit,
                    )
                )
            )
        ).one()
    )

    anomalies = inv_entities + inv_conns + far_future_events
    score = round(max(0.0, 100.0 - anomalies * 5.0), 2)
    status: CheckStatus = (
        "pass" if anomalies == 0 else ("warn" if anomalies <= 5 else "fail")
    )
    failures: list[str] = []
    if inv_entities:
        failures.append(f"{inv_entities} entities with ended_at < occurred_at")
    if inv_conns:
        failures.append(f"{inv_conns} connections with end_time < start_time")
    if far_future_events:
        failures.append(f"{far_future_events} events with occurred_at > now + 3d")

    return QualityCheckResult(
        name="temporal_validity",
        category="integrity",
        status=status,
        weight=4.0,
        score=score,
        summary=f"{anomalies} temporal anomalies ({inv_entities} entities, {inv_conns} links, {far_future_events} future events)",
        metrics={
            "inverted_entities": inv_entities,
            "inverted_connections": inv_conns,
            "far_future_events": far_future_events,
        },
        sample_failures=failures,
    )


async def _check_ingestion_recency(
    session: AsyncSession,
    *,
    now: datetime,
) -> QualityCheckResult:
    latest_event = (
        await session.exec(
            select(func.max(col(Entity.occurred_at))).where(
                and_(
                    col(Entity.type) == EntityType.event,
                    col(Entity.occurred_at) <= now + timedelta(days=1),
                )
            )
        )
    ).one()
    latest_ingested = (
        await session.exec(select(func.max(col(Entity.ingested_at))))
    ).one()

    ref_ts = latest_ingested or latest_event
    if ref_ts is None:
        return QualityCheckResult(
            name="ingestion_recency",
            category="freshness",
            status="warn",
            weight=3.0,
            score=50.0,
            summary="No event or ingestion timestamps present",
        )

    age_hours = max(0.0, (now - ref_ts.replace(tzinfo=None)).total_seconds() / 3600.0)
    if age_hours <= 72.0:
        status: CheckStatus = "pass"
        score = 100.0
    elif age_hours <= 168.0:
        status = "warn"
        score = 70.0
    else:
        status = "fail"
        score = 25.0

    return QualityCheckResult(
        name="ingestion_recency",
        category="freshness",
        status=status,
        weight=3.0,
        score=score,
        summary=(
            f"Latest ingested_at={latest_ingested.isoformat() if latest_ingested else 'n/a'}, "
            f"latest event={latest_event.isoformat() if latest_event else 'n/a'} "
            f"(age {age_hours:.1f}h)"
        ),
        metrics={
            "latest_ingested_at": latest_ingested.isoformat()
            if latest_ingested
            else None,
            "latest_event_at": latest_event.isoformat() if latest_event else None,
            "age_hours": round(age_hours, 2),
        },
        sample_failures=(
            [f"Most recent ingested data is {age_hours:.1f}h old (SLA <= 72h)"]
            if status != "pass"
            else []
        ),
    )


async def _check_media_source_diversity(session: AsyncSession) -> QualityCheckResult:
    """Check #13: Media reliability coverage and Left / Center / Right source balance."""
    total_pubs = int(
        (
            await session.exec(
                select(func.count())
                .select_from(Entity)
                .where(col(Entity.type) == EntityType.publication)
            )
        ).one()
    )
    if total_pubs == 0:
        return QualityCheckResult(
            name="media_source_diversity",
            category="provenance",
            status="pass",
            weight=5.0,
            score=100.0,
            summary="No publications present to evaluate media diversity",
            metrics={"total_publications": 0},
        )

    rows = (
        await session.exec(
            select(
                col(Entity.media_leaning),
                func.count(),
                func.avg(col(Entity.media_reliability)),
            )
            .where(col(Entity.type) == EntityType.publication)
            .group_by(col(Entity.media_leaning))
        )
    ).all()

    by_leaning: dict[str, int] = {}
    rated_pubs = 0
    weighted_rel_sum = 0.0
    for leaning, cnt_raw, avg_rel in rows:
        cnt = int(cnt_raw)
        key = str(leaning) if leaning else "unclassified"
        by_leaning[key] = cnt
        if leaning is not None and leaning != "unknown":
            rated_pubs += cnt
            if avg_rel is not None:
                weighted_rel_sum += float(avg_rel) * cnt

    coverage = rated_pubs / total_pubs
    avg_reliability = (weighted_rel_sum / rated_pubs) if rated_pubs > 0 else 0.0
    left_cnt = by_leaning.get("left", 0) + by_leaning.get("center_left", 0)
    center_cnt = by_leaning.get("center", 0)
    right_cnt = by_leaning.get("right", 0) + by_leaning.get("center_right", 0)
    classified_total = left_cnt + center_cnt + right_cnt
    max_pole_share = (
        max(left_cnt, right_cnt) / classified_total if classified_total > 0 else 0.0
    )

    if classified_total == 0:
        score = 50.0
        status: CheckStatus = "warn"
    else:
        cov_pts = min(50.0, coverage * 100.0)
        rel_pts = avg_reliability * 30.0
        balance_pts = max(0.0, 20.0 - max(0.0, max_pole_share - 0.55) * 60.0)
        score = round(min(100.0, cov_pts + rel_pts + balance_pts), 2)
        status = (
            "pass"
            if coverage >= 0.30 and avg_reliability >= 0.65 and max_pole_share <= 0.70
            else "warn"
        )

    failures: list[str] = []
    if coverage < 0.30:
        failures.append(
            f"Only {coverage * 100:.1f}% of publications mapped to a rated MediaOutlet (review unclassified domains in /admin)"
        )
    if max_pole_share > 0.70:
        failures.append(
            f"Ideological skew detected: max single pole is {max_pole_share * 100:.1f}% of classified coverage"
        )

    return QualityCheckResult(
        name="media_source_diversity",
        category="provenance",
        status=status,
        weight=5.0,
        score=score,
        summary=(
            f"{rated_pubs:,}/{total_pubs:,} publications rated ({coverage * 100:.1f}%, "
            f"avg reliability {avg_reliability:.2f}); spectrum L={left_cnt:,} / C={center_cnt:,} / R={right_cnt:,}"
        ),
        metrics={
            "total_publications": total_pubs,
            "rated_publications": rated_pubs,
            "coverage": round(coverage, 4),
            "avg_reliability": round(avg_reliability, 3),
            "left_bucket": left_cnt,
            "center_bucket": center_cnt,
            "right_bucket": right_cnt,
            "by_leaning": by_leaning,
        },
        sample_failures=failures,
    )


async def run_quality_evaluation_pipeline(
    session: AsyncSession,
    *,
    golden_expectations: Sequence[GoldenLinkExpectation] = GOLDEN_LINK_EXPECTATIONS,
    now: datetime | None = None,
) -> QualityReport:
    """Run all 13 weighted data quality checks and return a structured `QualityReport`."""
    t0 = time.perf_counter()
    ref_now = (now or datetime.now(UTC)).replace(tzinfo=None)

    snapshot = await _collect_graph_snapshot(session)
    checks: list[QualityCheckResult] = [
        await _check_golden_links(session, golden_expectations),
        await _check_domain_schema_compliance(session),
        await _check_ner_person_hygiene(session),
        await _check_description_quality(session),
        await _check_regional_coverage(session),
        await _check_top_people_completeness(session),
        await _check_publication_timestamp_separation(session),
        await _check_provenance_coverage(session),
        await _check_weight_freshness_consistency(session, now=ref_now),
        await _check_duplicate_rate(session),
        await _check_temporal_validity(session, now=ref_now),
        await _check_ingestion_recency(session, now=ref_now),
        await _check_media_source_diversity(session),
    ]

    # Release the read-only MVCC transaction so callers (e.g. PipelineRun commit)
    # never collide with concurrent CockroachDB writers.
    await session.rollback()

    total_weight = sum(c.weight for c in checks) or 1.0
    overall_score = round(
        sum(c.score * c.weight for c in checks) / total_weight,
        2,
    )
    passed = sum(1 for c in checks if c.status == "pass")
    warned = sum(1 for c in checks if c.status == "warn")
    failed = sum(1 for c in checks if c.status == "fail")

    if failed > 0 or overall_score < 70.0:
        overall_status: CheckStatus = "fail"
    elif warned > 0 or overall_score < 88.0:
        overall_status = "warn"
    else:
        overall_status = "pass"

    return QualityReport(
        overall_status=overall_status,
        overall_score=overall_score,
        evaluated_at=ref_now.isoformat() + "Z",
        duration_ms=round((time.perf_counter() - t0) * 1000.0, 2),
        passed_checks=passed,
        warned_checks=warned,
        failed_checks=failed,
        graph_snapshot=snapshot,
        checks=checks,
    )
