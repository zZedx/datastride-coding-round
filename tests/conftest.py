"""Shared fixtures. Tests use a real MongoDB (the compose one), database MONGO_DB=*_test."""

from __future__ import annotations

from collections.abc import AsyncIterator

import pytest
import pytest_asyncio
from httpx import ASGITransport, AsyncClient
from pymongo import AsyncMongoClient

from scheduler.api.main import create_app
from scheduler.config import Settings
from scheduler.db import Db, ensure_indexes, make_client
from scheduler.seed import TenantSeed, demo_tenants, seed_tenants


@pytest.fixture(scope="session")
def settings() -> Settings:
    s = Settings()
    # Tests wipe their database, so refuse to run against anything that is not a test database.
    assert s.mongo_db.endswith("_test"), f"MONGO_DB must end with _test, got {s.mongo_db!r}"
    return s


@pytest.fixture(scope="session")
def tenants(settings: Settings) -> list[TenantSeed]:
    return demo_tenants(settings)


@pytest_asyncio.fixture(scope="session")
async def mongo_client(settings: Settings) -> AsyncIterator[AsyncMongoClient]:
    client = make_client(settings)
    await client.drop_database(settings.mongo_db)
    yield client
    await client.close()


@pytest_asyncio.fixture(scope="session")
async def db(mongo_client: AsyncMongoClient, settings: Settings) -> Db:
    database = mongo_client[settings.mongo_db]
    await ensure_indexes(database)
    return database


@pytest_asyncio.fixture(autouse=True)
async def clean_db(db: Db, tenants: list[TenantSeed]) -> AsyncIterator[None]:
    for name in ("jobs", "schedules", "scheduler_state", "tenants"):
        await db[name].delete_many({})
    await seed_tenants(db, tenants)
    yield


@pytest_asyncio.fixture
async def api(db: Db, settings: Settings) -> AsyncIterator[AsyncClient]:
    app = create_app(settings)
    app.state.db = db  # ASGITransport does not run the lifespan; share the test database.
    async with AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as client:
        yield client


def auth(key: str) -> dict[str, str]:
    return {"X-API-Key": key}
