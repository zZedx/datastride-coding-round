"""Shared fixtures. Tests use a real MongoDB (the compose one), database MONGO_DB=*_test."""

from __future__ import annotations

import asyncio
import os
import sys
import time
from asyncio.subprocess import Process
from collections.abc import AsyncIterator, Awaitable, Callable
from contextlib import asynccontextmanager
from typing import Any, TypeVar

import pytest
import pytest_asyncio
from bson import ObjectId
from httpx import ASGITransport, AsyncClient
from pymongo import AsyncMongoClient

from scheduler.api.main import create_app
from scheduler.config import Settings
from scheduler.core.jobs import build_job_doc
from scheduler.db import Db, db_now, ensure_indexes, make_client
from scheduler.models import JobCreate
from scheduler.seed import TenantSeed, demo_tenants, seed_tenants
from scheduler.worker.runner import Worker

T = TypeVar("T")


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


ALPHA_KEY = "demo-alpha-key-change-me"
BETA_KEY = "demo-beta-key-change-me"
GAMMA_KEY = "demo-gamma-key-change-me"


async def create_job(api: AsyncClient, key: str, **body: object) -> dict[str, Any]:
    body.setdefault("type", "echo")
    r = await api.post("/jobs", json=body, headers=auth(key))
    assert r.status_code == 201, r.text
    job: dict[str, Any] = r.json()
    return job


async def force_fields(db: Db, job_id: str, **fields: object) -> None:
    """Put a job into a state directly (for API tests that need running/dead/succeeded jobs)."""
    res = await db["jobs"].update_one({"_id": ObjectId(job_id)}, {"$set": fields})
    assert res.matched_count == 1


# ---------------------------------------------------------------- worker-level helpers

def fast(settings: Settings, **over: Any) -> Settings:
    """Short leases and backoff so lease/retry tests finish in about a second."""
    values: dict[str, Any] = {
        "lease_seconds": 1.0,
        "heartbeat_seconds": 0.25,
        "backoff_base_seconds": 0.05,
        "backoff_cap_seconds": 0.2,
        "idle_poll_min_seconds": 0.01,
        "idle_poll_max_seconds": 0.05,
        "worker_drain_seconds": 5.0,
    }
    values.update(over)
    return settings.model_copy(update=values)


async def insert_jobs(db: Db, tenant_id: str, n: int, **fields: Any) -> list[ObjectId]:
    """Insert n ready jobs built exactly like POST /jobs builds them."""
    now = await db_now(db)
    body = JobCreate(type=fields.pop("type", "echo"), payload=fields.pop("payload", {}),
                     priority=fields.pop("priority", 5), max_attempts=fields.pop("max_attempts", 3),
                     timeout_seconds=fields.pop("timeout_seconds", 300))
    docs = []
    for _ in range(n):
        doc = build_job_doc(tenant_id, body, now)
        doc.update(fields)
        docs.append(doc)
    if docs:
        await db["jobs"].insert_many(docs)
    return [d["_id"] for d in docs]


async def wait_until(pred: Callable[[], Awaitable[T]], timeout: float = 10.0, interval: float = 0.05) -> T:
    deadline = time.monotonic() + timeout
    while True:
        value = await pred()
        if value:
            return value
        if time.monotonic() > deadline:
            raise AssertionError(f"condition not met within {timeout}s")
        await asyncio.sleep(interval)


async def get_doc(db: Db, job_id: ObjectId) -> dict[str, Any]:
    doc = await db["jobs"].find_one({"_id": job_id})
    assert doc is not None
    return doc


@asynccontextmanager
async def running_worker(db: Db, settings: Settings, worker_id: str) -> AsyncIterator[Worker]:
    """An in-process worker loop (same code as the worker container) for the duration of a block."""
    worker = Worker(db, settings.model_copy(update={"worker_id": worker_id}))
    stop = asyncio.Event()
    task = asyncio.create_task(worker.run(stop))
    try:
        yield worker
    finally:
        stop.set()
        await asyncio.wait_for(task, timeout=15)


async def start_worker_process(worker_id: str, wrapper: list[str] | None = None, **env: Any) -> Process:
    """A real worker process (python -m scheduler.worker), for crash, SIGTERM and clock-skew tests."""
    full_env = {**os.environ, "WORKER_ID": worker_id, **{k.upper(): str(v) for k, v in env.items()}}
    return await asyncio.create_subprocess_exec(
        *(wrapper or []), sys.executable, "-m", "scheduler.worker", env=full_env,
        stdout=asyncio.subprocess.DEVNULL, stderr=asyncio.subprocess.DEVNULL,
    )


FAST_ENV = {"lease_seconds": 1.5, "heartbeat_seconds": 0.3, "backoff_base_seconds": 0.05,
            "backoff_cap_seconds": 0.2, "idle_poll_min_seconds": 0.02, "idle_poll_max_seconds": 0.1}
