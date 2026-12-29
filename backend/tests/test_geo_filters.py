import pytest
from httpx import AsyncClient


@pytest.mark.asyncio
async def test_geo_scope_country_and_city_filters(client: AsyncClient):
    """Verify DB-backed geo_scope (EU/NATO/US/EUROPE/WORLD), country, and city filtering."""
    # Seed editable DB geo_scope configs (populated in production from pipelines/data/geo_scopes.yaml)
    for scope_key, label, countries in (
        ("EU", "EU", ["PL", "DE", "FR"]),
        ("NATO", "NATO", ["PL", "US", "GB"]),
        ("EUROPE", "Europe", ["PL", "DE", "FR", "GB"]),
        ("US", "US", ["US"]),
    ):
        put_res = await client.put(
            "/api/admin/geo-scopes",
            json={"scope_key": scope_key, "label": label, "countries": countries},
        )
        assert put_res.status_code == 200

    resp_pl = await client.post(
        "/api/persons",
        json={
            "name": "Donald Tusk",
            "country_code": "PL",
            "country_name": "Poland",
            "region": "Masovian Voivodeship",
            "city": "Warsaw",
        },
    )
    assert resp_pl.status_code == 200
    assert resp_pl.json()["country_code"] == "PL"
    assert resp_pl.json()["city"] == "Warsaw"

    resp_us = await client.post(
        "/api/persons",
        json={
            "name": "George Washington",
            "country_code": "US",
            "country_name": "United States",
            "city": "Washington",
        },
    )
    assert resp_us.status_code == 200

    resp_jp = await client.post(
        "/api/persons",
        json={
            "name": "Shinzo Abe",
            "country_code": "JP",
            "country_name": "Japan",
            "city": "Tokyo",
        },
    )
    assert resp_jp.status_code == 200

    # EU scope returns only Poland
    eu_resp = await client.get("/api/persons?scope=EU")
    assert eu_resp.status_code == 200
    assert [p["name"] for p in eu_resp.json()["items"]] == ["Donald Tusk"]

    # EU,NATO,US,EUROPE returns Poland + US, excluding Japan
    west_resp = await client.get("/api/persons?scope=EU,NATO,US,EUROPE")
    assert west_resp.status_code == 200
    assert {p["name"] for p in west_resp.json()["items"]} == {
        "Donald Tusk",
        "George Washington",
    }

    # WORLD returns all three
    world_resp = await client.get("/api/persons?scope=WORLD")
    assert world_resp.status_code == 200
    assert len(world_resp.json()["items"]) == 3

    # City filter matches Warsaw
    city_resp = await client.get("/api/persons?city=warsaw")
    assert city_resp.status_code == 200
    assert [p["name"] for p in city_resp.json()["items"]] == ["Donald Tusk"]

    # Explicit country list
    country_resp = await client.get("/api/persons?country=JP,PL")
    assert country_resp.status_code == 200
    assert {p["name"] for p in country_resp.json()["items"]} == {
        "Donald Tusk",
        "Shinzo Abe",
    }
