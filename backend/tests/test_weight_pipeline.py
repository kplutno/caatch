import uuid
from datetime import UTC, datetime

import pytest
from httpx import AsyncClient
from sqlmodel.ext.asyncio.session import AsyncSession

from app.models.source import SourceReference


@pytest.mark.asyncio
async def test_link_weight_pipeline_persists_pair_weights_and_supports_incremental_refresh(
    client: AsyncClient,
    db_session: AsyncSession,
):
    """Verify per-(source_type, label, target_type) weights, provenance boost, and incremental TTL."""
    # Inspect configured pair policies
    pol_resp = await client.get("/api/system/weight-policies")
    assert pol_resp.status_code == 200
    policies = pol_resp.json()["policies"]
    assert len(policies) >= 6

    # Create entities across all 4 types
    pid = (await client.post("/api/persons", json={"name": "Leader A"})).json()["id"]
    now_iso = datetime.now(UTC).replace(tzinfo=None).isoformat()
    ev_recent = (
        await client.post(
            "/api/events",
            json={"name": "Today Summit", "occurred_at": now_iso},
        )
    ).json()["id"]
    city = (await client.post("/api/places", json={"name": "Warsaw"})).json()["id"]
    country = (await client.post("/api/places", json={"name": "Poland"})).json()["id"]

    # Create 3 distinct link types: person->event, event->place, place->place
    c_attend = (
        await client.post(
            "/api/connections",
            json={"source_id": pid, "target_id": ev_recent, "label": "ATTENDED"},
        )
    ).json()
    c_ev_loc = (
        await client.post(
            "/api/connections",
            json={"source_id": ev_recent, "target_id": city, "label": "LOCATED_IN"},
        )
    ).json()
    c_place_loc = (
        await client.post(
            "/api/connections",
            json={"source_id": city, "target_id": country, "label": "LOCATED_IN"},
        )
    ).json()

    # Run full link weight calculation pipeline
    run1 = await client.post("/api/system/refresh-weights?batch_size=100")
    assert run1.status_code == 200
    s1 = run1.json()
    assert s1["mode"] == "full"
    assert s1["links_processed"] == 3
    assert s1["links_updated"] == 3
    assert s1["entities_updated"] == 4

    # Fetch persisted connection weights
    conns_before = {
        c["id"]: c
        for c in (await client.get("/api/connections?page_size=20")).json()["items"]
    }
    w_attend_base = conns_before[c_attend["id"]]["weight"]
    w_ev_loc = conns_before[c_ev_loc["id"]]["weight"]
    w_place_loc = conns_before[c_place_loc["id"]]["weight"]

    assert w_attend_base > w_ev_loc > w_place_loc > 0
    assert conns_before[c_attend["id"]]["weight_updated_at"] is not None

    # Adding verified provenance sources to c_attend boosts its weight on next refresh
    for i in range(3):
        db_session.add(
            SourceReference(
                target_type="connection",
                target_id=uuid.UUID(c_attend["id"]),
                source_name="gdelt_news",
                external_id=f"src-{i}",
                url=f"https://news.example.org/article-{i}",
                fetched_at=datetime(2026, 12, 28, 12, 0),
            )
        )
    await db_session.commit()

    # Incremental refresh with stale_after_hours=6 skips freshly updated links
    run_inc = await client.post("/api/system/refresh-weights?stale_after_hours=6")
    assert run_inc.status_code == 200
    assert run_inc.json()["mode"] == "incremental"
    assert run_inc.json()["links_processed"] == 0

    # Full refresh picks up the provenance confidence boost
    run_full = await client.post("/api/system/refresh-weights")
    assert run_full.status_code == 200
    conns_after = {
        c["id"]: c
        for c in (await client.get("/api/connections?page_size=20")).json()["items"]
    }
    assert conns_after[c_attend["id"]]["weight"] > w_attend_base

    # Person's relevance_score reflects the category-saturated + trending rollup of their link
    from app.services.freshness import compute_entity_relevance_score

    w_after = conns_after[c_attend["id"]]["weight"]
    person_data = (await client.get(f"/api/persons/{pid}")).json()
    expected_score = compute_entity_relevance_score(
        event_weight_sum=w_after,
        mention_weight_sum=0.0,
        structural_weight_sum=0.0,
        weight_24h=w_after,
        weight_14d=w_after,
    )
    assert person_data["relevance_score"] == pytest.approx(expected_score, rel=1e-3)
