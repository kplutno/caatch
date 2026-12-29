import pytest
from httpx import AsyncClient

pytestmark = pytest.mark.asyncio


async def test_user_crud_and_pagination(client: AsyncClient):
    # 1. Read initial paginated users list (contains the authenticated test admin)
    resp = await client.get("/api/users")
    assert resp.status_code == 200
    body = resp.json()
    assert body["total"] == 1
    assert body["items"][0]["email"] == "admin@caatch.app"
    assert body["page"] == 1
    assert body["total_pages"] == 1

    # 2. Create users (admin client)
    user_payload = {
        "name": "Test User",
        "email": "test@example.com",
        "password": "StrongPassword123",
    }
    resp = await client.post("/api/users", json=user_payload)
    assert resp.status_code == 200
    user_data = resp.json()
    assert user_data["name"] == "Test User"
    assert user_data["role"] == "user"
    assert "password_hash" not in user_data
    assert "id" in user_data

    # 3. Prevent duplicate emails
    resp = await client.post("/api/users", json=user_payload)
    assert resp.status_code == 400
    assert "Email already exists" in resp.json()["detail"]

    # 4. Create additional users and verify real SQL pagination & search
    for idx in range(2, 6):
        r = await client.post(
            "/api/users",
            json={
                "name": f"Member {idx}",
                "email": f"member{idx}@example.com",
                "password": "StrongPassword123",
            },
        )
        assert r.status_code == 200

    p1 = (await client.get("/api/users?page=1&page_size=2")).json()
    assert p1["total"] == 6
    assert p1["total_pages"] == 3
    assert len(p1["items"]) == 2
    p3 = (await client.get("/api/users?page=3&page_size=2")).json()
    assert len(p3["items"]) == 2

    filtered = (await client.get("/api/users?search=member4")).json()
    assert filtered["total"] == 1
    assert filtered["items"][0]["email"] == "member4@example.com"
