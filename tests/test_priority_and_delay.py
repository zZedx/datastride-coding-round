"""4.2 priority (higher first, then oldest) and delayed jobs (never start before run_at)."""

from __future__ import annotations

from datetime import timedelta

from bson import ObjectId
from httpx import AsyncClient

from scheduler.config import Settings
from scheduler.core.leases import claim_next
from scheduler.db import Db, db_now
from tests.conftest import ALPHA_KEY, create_job, fast, get_doc, running_worker, wait_until


async def test_higher_priority_runs_first_inside_a_tenant_then_oldest_first(
    api: AsyncClient, db: Db, settings: Settings
) -> None:
    s = fast(settings, lease_seconds=60)
    low = await create_job(api, ALPHA_KEY, priority=1)
    high_old = await create_job(api, ALPHA_KEY, priority=9)
    mid = await create_job(api, ALPHA_KEY, priority=5)
    high_new = await create_job(api, ALPHA_KEY, priority=9)
    order = []
    while (job := await claim_next(db, "w", s)) is not None:
        order.append(str(job["_id"]))
    assert order == [high_old["id"], high_new["id"], mid["id"], low["id"]]


async def test_delayed_job_is_not_claimed_before_run_at(api: AsyncClient, db: Db, settings: Settings) -> None:
    s = fast(settings, lease_seconds=60)
    job = await create_job(api, ALPHA_KEY, delay_seconds=1.0)
    assert await claim_next(db, "w", s) is None
    claimed = await wait_until(lambda: claim_next(db, "w", s), timeout=5)
    assert str(claimed["_id"]) == job["id"]
    assert claimed["started_at"] >= claimed["run_at"]


async def test_delayed_job_never_starts_early_through_the_worker(api: AsyncClient, db: Db, settings: Settings) -> None:
    s = fast(settings)
    now = await db_now(db)
    job = await create_job(api, ALPHA_KEY, run_at=(now + timedelta(seconds=1.5)).isoformat())
    async with running_worker(db, s, "w-delay"):
        await wait_until(lambda: db["jobs"].find_one({"status": "succeeded"}), timeout=10)
    doc = await get_doc(db, ObjectId(job["id"]))
    assert doc["started_at"] >= doc["run_at"]
