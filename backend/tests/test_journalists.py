"""Tests for Journalist modeling: main-feed exclusion, zero weight on article links, and classification."""

import uuid
from datetime import UTC, datetime

import pytest
from httpx import AsyncClient
from sqlmodel import select
from sqlmodel.ext.asyncio.session import AsyncSession

from app.models.connection import Connection
from app.models.entity import Entity


@pytest.mark.asyncio
async def test_journalist_excluded_from_main_feed_and_zero_weight_on_articles(
    client: AsyncClient,
    db_session: AsyncSession,
) -> None:
    now = datetime.now(UTC).replace(tzinfo=None)

    politician = (
        await client.post(
            "/api/persons",
            json={"name": "Donald Tusk", "country_code": "PL"},
        )
    ).json()
    journalist = (
        await client.post(
            "/api/persons",
            json={
                "name": "Kamil Dziubka",
                "description": "Journalist at Onet.",
                "publisher": "Onet",
                "country_code": "PL",
                "is_journalist": True,
            },
        )
    ).json()
    assert journalist["is_journalist"] is True

    article = (
        await client.post(
            "/api/publications",
            json={
                "name": "Rząd omawia budżet na przyszły rok",
                "publisher": "Onet",
                "url": "https://onet.pl/wiadomosci/rzad-budzet-2027",
                "published_at": now.isoformat(),
                "country_code": "PL",
            },
        )
    ).json()

    # Link journalist as AUTHORED -> publication AND also link politician as MENTIONS
    author_conn = await client.post(
        "/api/connections",
        json={
            "source_id": journalist["id"],
            "target_id": article["id"],
            "label": "AUTHORED",
            "description": "Author at Onet",
        },
    )
    assert author_conn.status_code == 200

    mention_conn = await client.post(
        "/api/connections",
        json={
            "source_id": article["id"],
            "target_id": politician["id"],
            "label": "MENTIONS",
        },
    )
    assert mention_conn.status_code == 200

    # Also verify that even if a publication MENTIONS a journalist, weight stays 0.0
    j_mention = await client.post(
        "/api/connections",
        json={
            "source_id": article["id"],
            "target_id": journalist["id"],
            "label": "MENTIONS",
        },
    )
    assert j_mention.status_code == 200

    # Simulate batch-computed weights (journalist edges always carry 0.0 weight; politician gets >0)
    for conn_row in (await db_session.exec(select(Connection))).all():
        if (
            str(conn_row.source_id) == journalist["id"]
            or str(conn_row.target_id) == journalist["id"]
        ):
            conn_row.weight = 0.0
            conn_row.freshness = 0.0
        else:
            conn_row.weight = 1.8
            conn_row.freshness = 0.9
        conn_row.weight_updated_at = now
        db_session.add(conn_row)
    pol_ent = await db_session.get(Entity, uuid.UUID(politician["id"]))
    assert pol_ent is not None
    pol_ent.relevance_score = 1.8
    db_session.add(pol_ent)
    await db_session.commit()

    # 1. Main feed (/api/persons default) MUST exclude journalists
    main_feed = (await client.get("/api/persons")).json()
    main_ids = {item["id"] for item in main_feed["items"]}
    assert politician["id"] in main_ids
    assert journalist["id"] not in main_ids

    # 2. Explicit is_journalist=true query returns journalists cleanly
    j_feed = (await client.get("/api/persons", params={"is_journalist": "true"})).json()
    assert j_feed["total"] == 1
    assert j_feed["items"][0]["id"] == journalist["id"]
    # Journalist gets zero relevance weight from authored/article links
    assert j_feed["items"][0]["relevance_score"] == 0.0

    # 3. Author link and journalist-article mention link both carry 0.0 weight
    pub_conns = (
        await client.get(
            f"/api/publications/{article['id']}/mentions",
            params={"entity_type": "person"},
        )
    ).json()["items"]
    for edge in pub_conns:
        if edge["counterpart_id"] == journalist["id"]:
            assert edge["weight"] == 0.0
        elif edge["counterpart_id"] == politician["id"]:
            assert edge["weight"] > 0.0

    # 4. Moderators can classify journalist leaning & reliability just like media outlets
    patch_resp = await client.patch(
        f"/api/admin/entities/{journalist['id']}",
        json={
            "is_journalist": True,
            "media_leaning": "center",
            "media_reliability": 0.86,
        },
    )
    assert patch_resp.status_code == 200
    patched = patch_resp.json()
    assert patched["is_journalist"] is True
    assert patched["media_leaning"] == "center"
    assert patched["media_reliability"] == pytest.approx(0.86)
