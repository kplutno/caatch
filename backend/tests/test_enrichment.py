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
