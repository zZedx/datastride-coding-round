"""Requirement 4.1 (keys, 401, hashed storage), 4.3 (/health, error format), 7 (idempotent seed)."""

from __future__ import annotations

from httpx import AsyncClient

from scheduler.db import Db
from scheduler.seed import TenantSeed, seed_tenants
from tests.conftest import auth


async def test_health_reports_api_and_database_up(api: AsyncClient) -> None:
    r = await api.get("/health")
    assert r.status_code == 200
    assert r.json() == {"status": "ok", "database": "ok"}


async def test_missing_api_key_gets_401_in_error_format(api: AsyncClient) -> None:
    r = await api.get("/me")
    assert r.status_code == 401
    assert r.json()["error"]["code"] == "unauthorized"


async def test_wrong_api_key_gets_401(api: AsyncClient) -> None:
    r = await api.get("/me", headers=auth("not-a-real-key"))
    assert r.status_code == 401
    assert r.json()["error"]["code"] == "unauthorized"


async def test_each_key_identifies_its_own_tenant(api: AsyncClient, tenants: list[TenantSeed]) -> None:
    for t in tenants:
        r = await api.get("/me", headers=auth(t.api_key))
        assert r.status_code == 200
        assert r.json() == {"tenant_id": t.id, "name": t.name, "weight": t.weight}


async def test_seed_creates_three_tenants_with_weights_1_1_3(db: Db) -> None:
    weights = sorted([d["weight"] async for d in db["tenants"].find({})])
    assert weights == [1, 1, 3]


async def test_seed_twice_creates_no_duplicates(db: Db, tenants: list[TenantSeed]) -> None:
    await seed_tenants(db, tenants)
    await seed_tenants(db, tenants)
    assert await db["tenants"].count_documents({}) == 3


async def test_api_keys_are_stored_hashed_not_plain(db: Db, tenants: list[TenantSeed]) -> None:
    async for doc in db["tenants"].find({}):
        raw = str(doc)
        for t in tenants:
            assert t.api_key not in raw
        assert len(doc["api_key_hash"]) == 64


async def test_unknown_route_uses_the_same_error_format(api: AsyncClient) -> None:
    r = await api.get("/nope")
    assert r.status_code == 404
    assert set(r.json()["error"]) == {"code", "message", "details"}
