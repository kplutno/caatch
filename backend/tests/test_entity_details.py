import pytest
from httpx import AsyncClient


@pytest.mark.asyncio
async def test_organization_and_place_detail_and_connections_endpoints(
    client: AsyncClient,
) -> None:
    # Create person, organization, place, and event
    person = (
        await client.post(
            "/api/persons",
            json={"name": "Radosław Sikorski", "description": "Foreign Minister"},
        )
    ).json()
    org = (
        await client.post(
            "/api/organizations",
            json={
                "name": "European Union",
                "city": "Brussels",
                "country_name": "Belgium",
                "description": "Political and economic union.",
            },
        )
    ).json()
    place = (
        await client.post(
            "/api/places",
            json={
                "name": "Warsaw",
                "place_kind": "city",
                "country_code": "PL",
                "country_name": "Poland",
                "description": "Capital of Poland.",
            },
        )
    ).json()
    event = (
        await client.post(
            "/api/events",
            json={"name": "EU Ministerial Warsaw", "country_code": "PL"},
        )
    ).json()

    # Link person -> organization and event -> place
    r1 = await client.post(
        "/api/connections",
        json={
            "source_id": person["id"],
            "target_id": org["id"],
            "label": "MEMBER_OF",
        },
    )
    assert r1.status_code == 200
    r2 = await client.post(
        "/api/connections",
        json={
            "source_id": event["id"],
            "target_id": place["id"],
            "label": "LOCATED_IN",
        },
    )
    assert r2.status_code == 200

    # Organization detail & connections
    org_detail = await client.get(
        f"/api/organizations/{org['id']}?include_sources=true"
    )
    assert org_detail.status_code == 200
    assert org_detail.json()["name"] == "European Union"
    assert isinstance(org_detail.json()["sources"], list)

    org_conns = await client.get(
        f"/api/organizations/{org['id']}/connections?entity_type=person"
    )
    assert org_conns.status_code == 200
    org_items = org_conns.json()["items"]
    assert len(org_items) == 1
    assert org_items[0]["counterpart_id"] == person["id"]
    assert org_items[0]["counterpart_type"] == "person"

    # Place detail & connections
    place_detail = await client.get(f"/api/places/{place['id']}?include_sources=true")
    assert place_detail.status_code == 200
    assert place_detail.json()["name"] == "Warsaw"
    assert isinstance(place_detail.json()["sources"], list)

    place_conns = await client.get(
        f"/api/places/{place['id']}/connections?entity_type=event"
    )
    assert place_conns.status_code == 200
    place_items = place_conns.json()["items"]
    assert len(place_items) == 1
    assert place_items[0]["counterpart_id"] == event["id"]
    assert place_items[0]["counterpart_type"] == "event"
