"""Tests for Round 2 Data Quality Evaluation & Golden-Link Verification Pipeline."""

from datetime import UTC, datetime, timedelta

import pytest
from httpx import AsyncClient
from sqlmodel.ext.asyncio.session import AsyncSession

from app.models.connection import Connection, ConnectionLabel
from app.models.entity import Entity, EntityType
from app.models.source import SourceReference
from app.services.quality_pipeline import (
    GoldenLinkExpectation,
    run_quality_evaluation_pipeline,
)


@pytest.mark.asyncio
async def test_quality_pipeline_passes_on_clean_golden_graph(
    db_session: AsyncSession,
) -> None:
    now = datetime.now(UTC).replace(tzinfo=None)

    # Create clean entities across World/Europe/US/Poland
    tusk = Entity(
        type=EntityType.person,
        name="Donald Tusk",
        description="Polish politician serving as Prime Minister of Poland.",
        country_code="PL",
        country_name="Poland",
        external_id="Q946",
        relevance_score=95.0,
        connection_count=3,
        ingested_at=now - timedelta(hours=2),
    )
    sikorski = Entity(
        type=EntityType.person,
        name="Radosław Sikorski",
        description="Polish politician and Minister of Foreign Affairs.",
        country_code="PL",
        country_name="Poland",
        external_id="Q58085",
        relevance_score=80.0,
        connection_count=2,
        ingested_at=now - timedelta(hours=2),
    )
    rubio = Entity(
        type=EntityType.person,
        name="Marco Rubio",
        description="American politician serving as United States Secretary of State.",
        country_code="US",
        country_name="United States",
        external_id="Q324546",
        relevance_score=90.0,
        connection_count=2,
        ingested_at=now - timedelta(hours=2),
    )
    trump = Entity(
        type=EntityType.person,
        name="Donald Trump",
        description="American politician and President of the United States.",
        country_code="US",
        country_name="United States",
        external_id="Q22686",
        relevance_score=100.0,
        connection_count=2,
        ingested_at=now - timedelta(hours=2),
    )
    macron = Entity(
        type=EntityType.person,
        name="Emmanuel Macron",
        description="French politician serving as President of France.",
        country_code="FR",
        country_name="France",
        external_id="Q3052772",
        relevance_score=85.0,
        connection_count=2,
        ingested_at=now - timedelta(hours=2),
    )

    po = Entity(
        type=EntityType.organization,
        name="Civic Platform",
        description="Polish liberal-conservative political party.",
        country_code="PL",
        ingested_at=now - timedelta(hours=2),
    )
    gop = Entity(
        type=EntityType.organization,
        name="Republican Party",
        description="Major political party in the United States.",
        country_code="US",
        ingested_at=now - timedelta(hours=2),
    )
    poland = Entity(
        type=EntityType.place,
        name="Poland",
        description="Country in Central Europe.",
        country_code="PL",
        ingested_at=now - timedelta(hours=2),
    )
    summit = Entity(
        type=EntityType.event,
        name="EU-US Security Summit",
        description="Transatlantic diplomatic summit in Warsaw.",
        country_code="PL",
        occurred_at=now - timedelta(hours=6),
        ended_at=now - timedelta(hours=4),
        ingested_at=now - timedelta(hours=2),
    )
    pub = Entity(
        type=EntityType.publication,
        name="Reuters: EU-US leaders meet in Warsaw",
        description="Coverage of the transatlantic summit.",
        url="https://www.reuters.com/world/eu-us-summit",
        publisher="Reuters",
        media_leaning="center",
        media_reliability=0.96,
        published_at=now - timedelta(hours=5),
        ingested_at=now - timedelta(hours=2),
    )

    entities = [tusk, sikorski, rubio, trump, macron, po, gop, poland, summit, pub]
    for ent in entities:
        db_session.add(ent)
    await db_session.flush()

    conns = [
        Connection(
            source_id=tusk.id,
            target_id=po.id,
            label=ConnectionLabel.MEMBER_OF,
            freshness=0.9,
            weight=1.8,
            weight_updated_at=now - timedelta(hours=1),
        ),
        Connection(
            source_id=tusk.id,
            target_id=poland.id,
            label=ConnectionLabel.LOCATED_IN,
            freshness=0.95,
            weight=1.4,
            weight_updated_at=now - timedelta(hours=1),
        ),
        Connection(
            source_id=tusk.id,
            target_id=summit.id,
            label=ConnectionLabel.ATTENDED,
            freshness=0.98,
            weight=2.1,
            weight_updated_at=now - timedelta(hours=1),
        ),
        Connection(
            source_id=sikorski.id,
            target_id=po.id,
            label=ConnectionLabel.MEMBER_OF,
            freshness=0.9,
            weight=1.7,
            weight_updated_at=now - timedelta(hours=1),
        ),
        Connection(
            source_id=sikorski.id,
            target_id=summit.id,
            label=ConnectionLabel.ATTENDED,
            freshness=0.95,
            weight=2.0,
            weight_updated_at=now - timedelta(hours=1),
        ),
        Connection(
            source_id=rubio.id,
            target_id=gop.id,
            label=ConnectionLabel.MEMBER_OF,
            freshness=0.9,
            weight=1.7,
            weight_updated_at=now - timedelta(hours=1),
        ),
        Connection(
            source_id=rubio.id,
            target_id=summit.id,
            label=ConnectionLabel.ATTENDED,
            freshness=0.95,
            weight=2.0,
            weight_updated_at=now - timedelta(hours=1),
        ),
        Connection(
            source_id=trump.id,
            target_id=gop.id,
            label=ConnectionLabel.MEMBER_OF,
            freshness=0.9,
            weight=1.9,
            weight_updated_at=now - timedelta(hours=1),
        ),
        Connection(
            source_id=trump.id,
            target_id=summit.id,
            label=ConnectionLabel.ATTENDED,
            freshness=0.92,
            weight=1.9,
            weight_updated_at=now - timedelta(hours=1),
        ),
        Connection(
            source_id=macron.id,
            target_id=summit.id,
            label=ConnectionLabel.ATTENDED,
            freshness=0.92,
            weight=1.8,
            weight_updated_at=now - timedelta(hours=1),
        ),
        Connection(
            source_id=macron.id,
            target_id=poland.id,
            label=ConnectionLabel.LOCATED_IN,
            freshness=0.85,
            weight=1.1,
            weight_updated_at=now - timedelta(hours=1),
        ),
        Connection(
            source_id=pub.id,
            target_id=summit.id,
            label=ConnectionLabel.MENTIONS,
            freshness=0.98,
            weight=1.5,
            weight_updated_at=now - timedelta(hours=1),
        ),
    ]
    for c in conns:
        db_session.add(c)

    for ent in entities:
        db_session.add(
            SourceReference(
                target_type=str(getattr(ent.type, "value", ent.type)),
                target_id=ent.id,
                source_name="wikipedia",
                external_id=ent.external_id or ent.name,
                url=f"https://en.wikipedia.org/wiki/{ent.name.replace(' ', '_')}",
                fetched_at=now - timedelta(hours=2),
            )
        )
    await db_session.commit()

    custom_golden = (
        GoldenLinkExpectation(
            person_name="Donald Tusk",
            expected_country_code="PL",
            label=ConnectionLabel.MEMBER_OF,
            counterpart_type=EntityType.organization,
            acceptable_counterparts=("Civic Platform",),
            rationale="PM of Poland",
        ),
        GoldenLinkExpectation(
            person_name="Marco Rubio",
            expected_country_code="US",
            label=ConnectionLabel.MEMBER_OF,
            counterpart_type=EntityType.organization,
            acceptable_counterparts=("Republican Party",),
            rationale="US Secretary of State",
        ),
    )

    report = await run_quality_evaluation_pipeline(
        db_session, golden_expectations=custom_golden, now=now
    )
    assert report.overall_status == "pass"
    assert report.overall_score >= 95.0
    assert report.failed_checks == 0
    assert len(report.checks) == 13
    by_name = {c.name: c for c in report.checks}
    assert by_name["golden_links"].status == "pass"
    assert by_name["domain_schema_compliance"].status == "pass"
    assert by_name["ner_person_hygiene"].status == "pass"
    assert by_name["description_quality"].status == "pass"
    assert by_name["publication_timestamp_separation"].status == "pass"
    assert by_name["temporal_validity"].status == "pass"


@pytest.mark.asyncio
async def test_quality_pipeline_detects_defects_and_exposes_api_reports(
    client: AsyncClient,
    db_session: AsyncSession,
) -> None:
    now = datetime.now(UTC).replace(tzinfo=None)

    # Inject intentional defects across multiple quality checks:
    # 1. Junk person + placeholder description
    junk_person = Entity(
        type=EntityType.person,
        name="A Christmas Carol",
        description="Public figure mentioned in London coverage.",
        relevance_score=50.0,
        ingested_at=now,
    )
    # 2. Disallowed schema connection (place ATTENDED person) + self-loop
    place = Entity(
        type=EntityType.place,
        name="Warsaw",
        ingested_at=now,
    )
    # 3. Inverted event dates + publication leaking occurred_at
    bad_event = Entity(
        type=EntityType.event,
        name="Broken Summit",
        occurred_at=now - timedelta(hours=1),
        ended_at=now - timedelta(hours=5),
        ingested_at=now,
    )
    bad_pub = Entity(
        type=EntityType.publication,
        name="Misdated Article",
        occurred_at=now - timedelta(hours=2),
        published_at=None,
        ingested_at=now,
    )
    for e in (junk_person, place, bad_event, bad_pub):
        db_session.add(e)
    await db_session.flush()

    # Disallowed edge + self-loop
    db_session.add(
        Connection(
            source_id=place.id,
            target_id=junk_person.id,
            label=ConnectionLabel.ATTENDED,
        )
    )
    db_session.add(
        Connection(
            source_id=place.id,
            target_id=place.id,
            label=ConnectionLabel.LOCATED_IN,
        )
    )
    await db_session.commit()

    resp = await client.post("/api/system/quality-check")
    assert resp.status_code == 200
    body = resp.json()
    assert body["overall_status"] == "fail"
    assert body["failed_checks"] >= 3

    by_name = {c["name"]: c for c in body["checks"]}
    assert by_name["golden_links"]["status"] == "fail"
    assert by_name["domain_schema_compliance"]["status"] == "fail"
    assert by_name["domain_schema_compliance"]["metrics"]["invalid_edges"] >= 1
    assert by_name["domain_schema_compliance"]["metrics"]["self_loops"] == 1
    assert by_name["ner_person_hygiene"]["status"] == "fail"
    assert by_name["description_quality"]["metrics"]["placeholder_count"] == 1
    assert by_name["publication_timestamp_separation"]["status"] == "fail"
    assert by_name["temporal_validity"]["metrics"]["inverted_entities"] == 1

    # Verify report is persisted in pipeline_run and queryable via GET /api/system/quality-reports
    hist_resp = await client.get("/api/system/quality-reports")
    assert hist_resp.status_code == 200
    items = hist_resp.json()["items"]
    assert len(items) == 1
    assert items[0]["pipeline_name"] == "quality_check"
    assert items[0]["status"] == "succeeded"
    assert items[0]["summary"]["overall_status"] == "fail"
