"""Tests for Polars LazyFrame transformation, occurred_at, validation, and provenance."""

from datetime import UTC, datetime
from typing import Any

from caatch_ingestion.ids import entity_uuid
from caatch_ingestion.sources.base import WikipediaSummary
from caatch_ingestion.transform import (
    parse_wikidata_time,
    transform_wikidata_snapshot,
)


def _claim_entity(
    qid: str,
    *,
    start: str | None = None,
    end: str | None = None,
    ref_url: str | None = None,
    ref_title: str | None = None,
) -> dict[str, Any]:
    claim: dict[str, Any] = {
        "rank": "normal",
        "mainsnak": {
            "snaktype": "value",
            "datavalue": {"type": "wikibase-entityid", "value": {"id": qid}},
        },
    }
    qualifiers: dict[str, Any] = {}
    if start:
        qualifiers["P580"] = [
            {
                "snaktype": "value",
                "datavalue": {"type": "time", "value": {"time": start}},
            }
        ]
    if end:
        qualifiers["P582"] = [
            {
                "snaktype": "value",
                "datavalue": {"type": "time", "value": {"time": end}},
            }
        ]
    if qualifiers:
        claim["qualifiers"] = qualifiers
    if ref_url:
        snaks: dict[str, Any] = {
            "P854": [{"snaktype": "value", "datavalue": {"value": ref_url}}]
        }
        if ref_title:
            snaks["P1476"] = [
                {"snaktype": "value", "datavalue": {"value": {"text": ref_title}}}
            ]
        claim["references"] = [{"snaks": snaks}]
    return claim


def _claim_time(raw_time: str) -> dict[str, Any]:
    return {
        "rank": "normal",
        "mainsnak": {
            "snaktype": "value",
            "datavalue": {"type": "time", "value": {"time": raw_time}},
        },
    }


def _sample_raw_entities() -> dict[str, dict[str, Any]]:
    return {
        "Q161227": {
            "id": "Q161227",
            "lastrevid": 1001,
            "modified": "2026-01-01T00:00:00Z",
            "labels": {"en": {"value": "Yalta Conference"}},
            "descriptions": {"en": {"value": "1945 World War II summit"}},
            "sitelinks": {"enwiki": {"title": "Yalta Conference"}},
            "claims": {
                "P31": [_claim_entity("Q1072326")],
                "P580": [_claim_time("+1945-02-04T00:00:00Z")],
                "P582": [_claim_time("+1945-02-11T00:00:00Z")],
                "P710": [
                    _claim_entity(
                        "Q8016",
                        ref_url="https://history.state.gov/milestones/yalta",
                        ref_title="Office of the Historian: Yalta",
                    )
                ],
                "P276": [_claim_entity("Q128499")],
            },
        },
        "Q8016": {
            "id": "Q8016",
            "lastrevid": 2002,
            "modified": "2026-01-02T00:00:00Z",
            "labels": {"en": {"value": "Winston Churchill"}},
            "descriptions": {"en": {"value": "British Prime Minister"}},
            "sitelinks": {"enwiki": {"title": "Winston Churchill"}},
            "claims": {
                "P31": [_claim_entity("Q5")],
                "P569": [_claim_time("+1874-11-30T00:00:00Z")],
                "P102": [
                    _claim_entity(
                        "Q9626",
                        start="+1924-00-00T00:00:00Z",
                        end="+1965-01-24T00:00:00Z",
                    )
                ],
                "P27": [_claim_entity("Q145")],
            },
        },
        "Q9626": {
            "id": "Q9626",
            "lastrevid": 3003,
            "modified": "2026-01-03T00:00:00Z",
            "labels": {"en": {"value": "Conservative Party"}},
            "descriptions": {"en": {"value": "British political party"}},
            "claims": {
                "P31": [_claim_entity("Q7278")],
                "P17": [_claim_entity("Q145")],
            },
        },
        "Q128499": {
            "id": "Q128499",
            "lastrevid": 4004,
            "modified": "2026-01-04T00:00:00Z",
            "labels": {"en": {"value": "Yalta"}},
            "descriptions": {"en": {"value": "Resort city in Crimea"}},
            "claims": {"P31": [_claim_entity("Q515")]},
        },
        "Q145": {
            "id": "Q145",
            "lastrevid": 5005,
            "modified": "2026-01-05T00:00:00Z",
            "labels": {"en": {"value": "United Kingdom"}},
            "descriptions": {"en": {"value": "Country in Europe"}},
            "claims": {"P31": [_claim_entity("Q3624078")]},
        },
    }


def test_parse_wikidata_time_handles_partial_and_bce_dates() -> None:
    assert parse_wikidata_time("+1945-02-04T00:00:00Z") == datetime(1945, 2, 4, 0, 0)
    assert parse_wikidata_time("+1924-00-00T00:00:00Z") == datetime(1924, 1, 1, 0, 0)
    assert parse_wikidata_time("-0044-03-15T00:00:00Z") is None
    assert parse_wikidata_time(None) is None


def test_transform_extracts_entities_occurred_at_connections_and_provenance() -> None:
    now = datetime(2026, 6, 1, 12, 0, tzinfo=UTC)
    wiki = {
        "Yalta Conference": WikipediaSummary(
            title="Yalta Conference",
            extract="The Yalta Conference was a 1945 meeting of Allied leaders.",
            url="https://en.wikipedia.org/wiki/Yalta_Conference",
            permalink_url="https://en.wikipedia.org/w/index.php?oldid=99999",
            revision_id="99999",
            fetched_at=now,
        )
    }

    ds = transform_wikidata_snapshot(
        _sample_raw_entities(),
        wikipedia_summaries=wiki,
        fetched_at=now,
    )

    assert ds.entity_counts() == {
        "person": 1,
        "event": 1,
        "place": 2,
        "organization": 1,
        "publication": 0,
    }

    event_row = ds.entities_of_type("event").to_dicts()[0]
    assert event_row["name"] == "Yalta Conference"
    assert event_row["occurred_at"] == datetime(1945, 2, 4, 0, 0)
    assert event_row["ended_at"] == datetime(1945, 2, 11, 0, 0)
    assert "Allied leaders" in event_row["description"]

    person_row = ds.entities_of_type("person").to_dicts()[0]
    assert person_row["occurred_at"] == datetime(1874, 11, 30, 0, 0)

    conns = ds.connections.to_dicts()
    labels = {c["label"] for c in conns}
    assert labels == {"ATTENDED", "MEMBER_OF", "LOCATED_IN"}

    member_conn = next(c for c in conns if c["label"] == "MEMBER_OF")
    assert member_conn["source_id"] == entity_uuid("wikidata", "Q8016")
    assert member_conn["target_id"] == entity_uuid("wikidata", "Q9626")
    assert member_conn["start_time"] == datetime(1924, 1, 1, 0, 0)
    assert member_conn["end_time"] == datetime(1965, 1, 24, 0, 0)

    for c in conns:
        if c["label"] != "MEMBER_OF":
            assert c["start_time"] is None
            assert c["end_time"] is None

    urls = set(ds.sources["url"].to_list())
    assert "https://www.wikidata.org/wiki/Q161227" in urls
    assert "https://en.wikipedia.org/w/index.php?oldid=99999" in urls
    assert "https://www.wikidata.org/wiki/Q161227#P710" in urls
    assert "https://history.state.gov/milestones/yalta" in urls

    assert ds.catalog.height == 5
    assert set(ds.catalog["status"].to_list()) == {"active"}
