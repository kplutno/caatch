import uuid

import httpx
import pytest
from httpx import AsyncClient
from sqlmodel import select
from sqlmodel.ext.asyncio.session import AsyncSession

from app.models.source import SourceReference
from app.services.enrichment_pipeline import run_description_enrichment_pipeline


@pytest.mark.asyncio
async def test_bio_enrichment_replaces_placeholders_and_attaches_wikipedia_source(
    client: AsyncClient,
    db_session: AsyncSession,
):
    """Verify real Wikipedia bios replace GDELT placeholders and unresolved placeholders clear."""
    p_known = (
        await client.post(
            "/api/persons",
            json={
                "name": "Marco Rubio",
                "description": "Public figure mentioned in Washington, United States coverage",
            },
        )
    ).json()
    p_unknown = (
        await client.post(
            "/api/persons",
            json={
                "name": "Zzz Unknown Local Commentator 999",
                "description": "Public figure mentioned in Austin, United States coverage",
            },
        )
    ).json()
    p_disambig = (
        await client.post(
            "/api/persons",
            json={
                "name": "John Smith",
                "description": "Public figure mentioned in London, United Kingdom coverage",
            },
        )
    ).json()
    org_missing = (
        await client.post(
            "/api/organizations",
            json={"name": "NATO", "description": None},
        )
    ).json()

    def _mock_handler(request: httpx.Request) -> httpx.Response:
        if "wikidata.org" in str(request.url):
            props = request.url.params.get("props", "")
            if props == "claims":
                return httpx.Response(
                    200,
                    json={
                        "entities": {
                            "Q324546": {
                                "id": "Q324546",
                                "claims": {
                                    "P569": [
                                        {
                                            "rank": "normal",
                                            "mainsnak": {
                                                "snaktype": "value",
                                                "datavalue": {
                                                    "value": {
                                                        "time": "+1971-05-28T00:00:00Z"
                                                    }
                                                },
                                            },
                                        }
                                    ],
                                    "P102": [
                                        {
                                            "rank": "normal",
                                            "mainsnak": {
                                                "snaktype": "value",
                                                "datavalue": {
                                                    "value": {"id": "Q29468"}
                                                },
                                            },
                                        }
                                    ],
                                    "P27": [
                                        {
                                            "rank": "normal",
                                            "mainsnak": {
                                                "snaktype": "value",
                                                "datavalue": {"value": {"id": "Q30"}},
                                            },
                                        }
                                    ],
                                },
                            }
                        }
                    },
                )
            return httpx.Response(
                200,
                json={
                    "entities": {
                        "Q29468": {
                            "id": "Q29468",
                            "labels": {"en": {"value": "Republican Party"}},
                            "descriptions": {
                                "en": {"value": "Political party in the United States"}
                            },
                        },
                        "Q30": {
                            "id": "Q30",
                            "labels": {"en": {"value": "United States"}},
                            "descriptions": {
                                "en": {"value": "Country in North America"}
                            },
                        },
                    }
                },
            )
        return httpx.Response(
            200,
            json={
                "query": {
                    "redirects": [
                        {
                            "from": "NATO",
                            "to": "NATO",
                        }
                    ],
                    "pages": [
                        {
                            "title": "Marco Rubio",
                            "lastrevid": 123456789,
                            "extract": "Marco Antonio Rubio is an American politician, attorney, and diplomat serving as the United States Secretary of State.",
                            "pageprops": {"wikibase_item": "Q324546"},
                        },
                        {
                            "title": "Zzz Unknown Local Commentator 999",
                            "missing": True,
                        },
                        {
                            "title": "John Smith",
                            "lastrevid": 987654,
                            "extract": "John Smith may refer to: several people.",
                            "pageprops": {"disambiguation": ""},
                        },
                        {
                            "title": "NATO",
                            "lastrevid": 555666777,
                            "extract": "The North Atlantic Treaty Organization is an intergovernmental military alliance between 32 member states.",
                            "pageprops": {"wikibase_item": "Q7184"},
                        },
                    ],
                }
            },
        )

    transport = httpx.MockTransport(_mock_handler)
    async with httpx.AsyncClient(transport=transport) as mock_http:
        stats = await run_description_enrichment_pipeline(
            db_session,
            limit=50,
            clear_unresolved_placeholders=True,
            http_client=mock_http,
        )

    assert stats.candidates_scanned == 4
    assert stats.enriched_count == 2
    assert stats.placeholders_cleared == 2
    assert stats.sources_added == 2
    assert stats.relations_added == 2

    # Marco Rubio now has real Wikipedia bio + provenance link + Wikidata org & place links!
    rubio = (
        await client.get(
            f"/api/persons/{p_known['id']}?include_sources=true&include_connections=true"
        )
    ).json()
    assert "Secretary of State" in rubio["description"]
    assert rubio["external_id"] == "Q324546"
    assert any(s["source_name"] == "wikipedia" for s in rubio["sources"])
    counterpart_names = {c["counterpart_name"] for c in rubio["top_connections"]}
    assert {"Republican Party", "United States"} <= counterpart_names

    # Unresolved & disambiguation placeholders are cleared to None instead of ugly boilerplate
    unknown = (await client.get(f"/api/persons/{p_unknown['id']}")).json()
    assert unknown["description"] is None
    disambig = (await client.get(f"/api/persons/{p_disambig['id']}")).json()
    assert disambig["description"] is None

    # NATO org enriched from NULL description + Wikipedia source persisted
    nato = (await client.get(f"/api/organizations/{org_missing['id']}")).json()
    assert "North Atlantic Treaty Organization" in nato["description"]
    nato_sources = list(
        (
            await db_session.exec(
                select(SourceReference).where(
                    SourceReference.target_id == uuid.UUID(org_missing["id"])
                )
            )
        ).all()
    )
    assert any(s.source_name == "wikipedia" for s in nato_sources)


@pytest.mark.asyncio
async def test_bio_enrichment_rejects_non_human_and_birth_year_homonym_conflicts(
    client: AsyncClient,
    db_session: AsyncSession,
):
    """Reject non-human Wikipedia/Wikidata pages (e.g. Estados Unidos) and wrong-DOB homonyms."""
    p_country = (
        await client.post(
            "/api/persons",
            json={
                "name": "Estados Unidos",
                "external_id": "gdelt_person:estados unidos",
                "description": "Public figure mentioned in United States coverage",
            },
        )
    ).json()
    p_mp = (
        await client.post(
            "/api/persons",
            json={
                "name": "Marcin Grabowski",
                "external_id": "sejm_mp:term10:mp:116",
                "occurred_at": "1981-04-06T00:00:00",
                "description": None,
            },
        )
    ).json()

    def _mock_handler(request: httpx.Request) -> httpx.Response:
        if "wikidata.org" in str(request.url):
            return httpx.Response(
                200,
                json={
                    "entities": {
                        "Q30": {
                            "id": "Q30",
                            "claims": {
                                "P31": [
                                    {
                                        "rank": "normal",
                                        "mainsnak": {
                                            "snaktype": "value",
                                            "datavalue": {"value": {"id": "Q6256"}},
                                        },
                                    }
                                ]
                            },
                        },
                        "Q9990001": {
                            "id": "Q9990001",
                            "claims": {
                                "P31": [
                                    {
                                        "rank": "normal",
                                        "mainsnak": {
                                            "snaktype": "value",
                                            "datavalue": {"value": {"id": "Q5"}},
                                        },
                                    }
                                ],
                                "P569": [
                                    {
                                        "rank": "normal",
                                        "mainsnak": {
                                            "snaktype": "value",
                                            "datavalue": {
                                                "value": {
                                                    "time": "+2000-05-21T00:00:00Z"
                                                }
                                            },
                                        },
                                    }
                                ],
                            },
                        },
                    }
                },
            )
        return httpx.Response(
            200,
            json={
                "query": {
                    "redirects": [
                        {"from": "Harry Potter", "to": "Harry Potter (character)"}
                    ],
                    "pages": [
                        {
                            "title": "United States",
                            "lastrevid": 111,
                            "extract": "The United States of America is a country primarily located in North America.",
                            "pageprops": {"wikibase_item": "Q30"},
                        },
                        {
                            "title": "Marcin Grabowski",
                            "lastrevid": 222,
                            "extract": "Marcin Grabowski (born 21 May 2000) is a Polish professional footballer.",
                            "pageprops": {"wikibase_item": "Q9990001"},
                        },
                    ],
                }
            },
        )

    transport = httpx.MockTransport(_mock_handler)
    async with httpx.AsyncClient(transport=transport) as mock_http:
        stats = await run_description_enrichment_pipeline(
            db_session,
            limit=50,
            clear_unresolved_placeholders=True,
            http_client=mock_http,
        )

    assert stats.enriched_count == 0
    country_after = (await client.get(f"/api/persons/{p_country['id']}")).json()
    assert country_after["description"] is None
    assert country_after["external_id"] == "gdelt_person:estados unidos"

    mp_after = (await client.get(f"/api/persons/{p_mp['id']}")).json()
    assert mp_after["description"] is None


@pytest.mark.asyncio
async def test_bio_enrichment_flags_fictional_characters_and_api_filters_them(
    client: AsyncClient,
    db_session: AsyncSession,
):
    """Fictional characters (e.g. Harry Potter) are kept, flagged is_fictional=True, and filterable."""
    hp = (
        await client.post(
            "/api/persons",
            json={
                "name": "Harry Potter",
                "external_id": "gdelt_person:harry potter",
                "description": None,
            },
        )
    ).json()
    assert hp["is_fictional"] is False

    actor = (
        await client.post(
            "/api/persons",
            json={
                "name": "Daniel Craig",
                "external_id": "gdelt_person:daniel craig",
                "description": None,
            },
        )
    ).json()

    def _mock_handler(request: httpx.Request) -> httpx.Response:
        if "wikidata.org" in str(request.url):
            return httpx.Response(
                200,
                json={
                    "entities": {
                        "Q3244512": {
                            "id": "Q3244512",
                            "claims": {
                                "P31": [
                                    {
                                        "rank": "normal",
                                        "mainsnak": {
                                            "snaktype": "value",
                                            "datavalue": {"value": {"id": "Q15632617"}},
                                        },
                                    }
                                ]
                            },
                        },
                        "Q4547": {
                            "id": "Q4547",
                            "claims": {
                                "P31": [
                                    {
                                        "rank": "normal",
                                        "mainsnak": {
                                            "snaktype": "value",
                                            "datavalue": {"value": {"id": "Q5"}},
                                        },
                                    }
                                ]
                            },
                        },
                    }
                },
            )
        return httpx.Response(
            200,
            json={
                "query": {
                    "redirects": [
                        {"from": "Harry Potter", "to": "Harry Potter (character)"}
                    ],
                    "pages": [
                        {
                            "title": "Harry Potter (character)",
                            "lastrevid": 333,
                            "extract": "Harry James Potter is a fictional character and the titular protagonist in J. K. Rowling's series of eponymous novels.",
                            "pageprops": {"wikibase_item": "Q3244512"},
                        },
                        {
                            "title": "Daniel Craig",
                            "lastrevid": 444,
                            "extract": "Daniel Wroughton Craig (born 2 March 1968) is an English actor best known for portraying the fictional secret agent James Bond.",
                            "pageprops": {"wikibase_item": "Q4547"},
                        },
                    ],
                }
            },
        )

    transport = httpx.MockTransport(_mock_handler)
    async with httpx.AsyncClient(transport=transport) as mock_http:
        stats = await run_description_enrichment_pipeline(
            db_session, limit=50, http_client=mock_http
        )

    assert stats.enriched_count == 2
    hp_after = (await client.get(f"/api/persons/{hp['id']}")).json()
    assert hp_after["is_fictional"] is True
    assert "fictional character" in hp_after["description"]

    # Real actor who portrayed a fictional character must remain is_fictional=False
    actor_after = (await client.get(f"/api/persons/{actor['id']}")).json()
    assert actor_after["is_fictional"] is False

    # API filter ?is_fictional=true / false works
    only_fiction = (await client.get("/api/persons?is_fictional=true")).json()["items"]
    assert [p["name"] for p in only_fiction] == ["Harry Potter"]
    only_real = (await client.get("/api/persons?is_fictional=false")).json()["items"]
    assert [p["name"] for p in only_real] == ["Daniel Craig"]
