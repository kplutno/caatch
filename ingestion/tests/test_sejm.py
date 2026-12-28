"""Unit tests for the official Sejm RP Open Data API adapter."""

from datetime import UTC, datetime

import httpx
import pytest

from caatch_ingestion.config import FetchConfig, SejmSourceConfig
from caatch_ingestion.sources.base import WikipediaSummary
from caatch_ingestion.sources.gdelt import normalize_entity_name
from caatch_ingestion.sources.sejm import SejmClient, transform_sejm_data


def test_transform_sejm_data_creates_mps_clubs_committees_places_and_sittings() -> None:
    now = datetime(2026, 12, 28, 19, 0, tzinfo=UTC)
    existing_tusk_id = "11111111-2222-3333-4444-555555555555"

    mps = [
        {
            "id": 401,
            "firstLastName": "Donald Tusk",
            "active": True,
            "birthDate": "1957-04-22",
            "club": "KO",
            "districtName": "Warszawa",
            "voivodeship": "mazowieckie",
        },
        {
            "id": 150,
            "firstLastName": "Jarosław Kaczyński",
            "active": True,
            "birthDate": "1949-06-18",
            "club": "PiS",
            "districtName": "Kielce",
            "voivodeship": "świętokrzyskie",
        },
    ]
    clubs = [
        {
            "id": "KO",
            "members": [{"id": 401, "joinDate": "2023-11-13", "function": "członek"}],
        },
        {
            "id": "PiS",
            "members": [{"id": 150, "joinDate": "2023-11-13", "function": "członek"}],
        },
    ]
    committees = [
        {
            "code": "SZA",
            "name": "Komisja Spraw Zagranicznych",
            "appointmentDate": "2023-11-21",
            "members": [{"id": 401, "joinDate": "2023-11-21", "function": "członek"}],
        }
    ]
    proceedings = [
        {
            "number": 25,
            "title": "25. Posiedzenie Sejmu RP",
            "dates": ["2026-12-18", "2026-12-19"],
        },
        {
            "number": 0,
            "title": "Planowane Posiedzenie w 2027",
            "dates": ["2027-09-08"],
        },
    ]

    ds = transform_sejm_data(
        mps=mps,
        clubs=clubs,
        committees=committees,
        proceedings=proceedings,
        known_by_name={
            ("person", normalize_entity_name("Donald Tusk")): existing_tusk_id
        },
        wiki_bios={
            "Jarosław Kaczyński": (
                "Jarosław Kaczyński is a Polish politician and leader of Law and Justice.",
                "https://en.wikipedia.org/w/index.php?oldid=123",
                "123",
            )
        },
        fetched_at=now,
    )

    # Donald Tusk reuses his existing Wikidata UUID (no duplicate person!)
    people = ds.entities_of_type("person").to_dicts()
    assert len(people) == 1
    assert people[0]["name"] == "Jarosław Kaczyński"
    assert people[0]["country_code"] == "PL"
    assert "Law and Justice" in (people[0]["description"] or "")

    # Organizations: Sejm RP + KO + PiS + Foreign Affairs Committee
    org_names = set(ds.entities_of_type("organization")["name"].to_list())
    assert "Sejm of the Republic of Poland" in org_names
    assert "Komisja Spraw Zagranicznych" in org_names
    assert any("Koalicja Obywatelska" in n for n in org_names)

    # Only past sitting #25 created as event (future 2027 sitting filtered out!)
    events = ds.entities_of_type("event").to_dicts()
    assert len(events) == 1
    assert events[0]["name"] == "Sejm RP Sitting #25 (Term 10)"
    assert events[0]["occurred_at"] == datetime(2026, 12, 18, 0, 0)
    assert events[0]["ended_at"] == datetime(2026, 12, 19, 0, 0)

    # Donald Tusk's existing UUID received MEMBER_OF (Sejm, KO, Committee) + ATTENDED sitting #25 + LOCATED_IN
    tusk_conns = ds.connections.filter(ds.connections["source_id"] == existing_tusk_id)
    labels = set(tusk_conns["label"].to_list())
    assert {"MEMBER_OF", "ATTENDED", "LOCATED_IN"} <= labels


@pytest.mark.asyncio
async def test_sejm_client_fetches_all_endpoints_and_enriches_wikipedia() -> None:
    now = datetime(2026, 12, 28, 19, 0, tzinfo=UTC)

    def _handler(request: httpx.Request) -> httpx.Response:
        path = request.url.path
        if path.endswith("/MP"):
            return httpx.Response(
                200,
                json=[
                    {
                        "id": 10,
                        "firstLastName": "Szymon Hołownia",
                        "active": True,
                        "club": "Polska2050",
                        "districtName": "Białystok",
                        "voivodeship": "podlaskie",
                    }
                ],
            )
        if path.endswith("/clubs"):
            return httpx.Response(200, json=[{"id": "Polska2050", "members": []}])
        if path.endswith("/committees"):
            return httpx.Response(200, json=[])
        if path.endswith("/proceedings"):
            return httpx.Response(
                200,
                json=[
                    {"number": 24, "title": "24. Posiedzenie", "dates": ["2026-12-10"]}
                ],
            )
        return httpx.Response(404)

    class _FakeWiki:
        async def fetch_summaries(
            self, titles: list[str]
        ) -> dict[str, WikipediaSummary]:
            return {
                "Szymon Hołownia": WikipediaSummary(
                    title="Szymon Hołownia",
                    extract="Szymon Hołownia is a Polish politician and Marshal of the Sejm.",
                    url="https://en.wikipedia.org/wiki/Szymon_Ho%C5%82ownia",
                    permalink_url="https://en.wikipedia.org/w/index.php?oldid=777",
                    revision_id="777",
                    fetched_at=now,
                )
            }

    async with httpx.AsyncClient(transport=httpx.MockTransport(_handler)) as http:
        client = SejmClient(
            FetchConfig(enrich_wikipedia=True),
            http_client=http,
            wikipedia_client=_FakeWiki(),  # type: ignore[arg-type]
        )
        res = await client.fetch_dataset(
            SejmSourceConfig(enabled=True, term=10, max_proceedings=5),
            fetched_at=now,
        )

    assert res.mps_count == 1
    assert res.clubs_count == 1
    person = res.dataset.entities_of_type("person").to_dicts()[0]
    assert person["name"] == "Szymon Hołownia"
    assert "Marshal of the Sejm" in (person["description"] or "")
    assert any(s["source_name"] == "wikipedia" for s in res.dataset.sources.to_dicts())
    assert any(s["source_name"] == "sejm_rp" for s in res.dataset.sources.to_dicts())
