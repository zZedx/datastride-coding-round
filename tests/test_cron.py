"""4.5 cron: with 3 workers running each due tick creates exactly one job; missed ticks create at most
one catch-up job; schedule API validation and tenant isolation."""

from __future__ import annotations

import asyncio
from datetime import timedelta
from typing import Any

import pytest
from bson import ObjectId
from httpx import AsyncClient

from scheduler.config import Settings
from scheduler.core.cron import fire_due, latest_tick
from scheduler.db import Db, db_now
from tests.conftest import ALPHA_KEY, BETA_KEY, auth, fast, running_worker, wait_until


async def make_schedule(api: AsyncClient, cron: str = "* * * * *", key: str = ALPHA_KEY, **extra: Any) -> dict[str, Any]:
    body = {"cron": cron, "job_template": {"type": "echo", "payload": {"from": "cron"}}, **extra}
    r = await api.post("/schedules", json=body, headers=auth(key))
    assert r.status_code == 201, r.text
    out: dict[str, Any] = r.json()
    return out


async def make_due(db: Db, schedule_id: str, ago: timedelta) -> None:
    """Pretend the schedule's next tick was `ago` in the past (aligned to a minute boundary)."""
    now = await db_now(db)
    due = latest_tick("* * * * *", now - ago)
    await db["schedules"].update_one({"_id": ObjectId(schedule_id)}, {"$set": {"next_run_at": due}})


@pytest.mark.parametrize("round_no", range(20))
async def test_three_workers_create_exactly_one_job_per_due_tick(api: AsyncClient, db: Db, round_no: int) -> None:
    sched = await make_schedule(api)
    await make_due(db, sched["id"], timedelta(seconds=1))
    created = await asyncio.gather(fire_due(db), fire_due(db), fire_due(db))  # 3 cron loops at once
    assert sum(len(c) for c in created) == 1
    assert await db["jobs"].count_documents({"schedule_id": ObjectId(sched["id"])}) == 1
    doc = await db["schedules"].find_one({"_id": ObjectId(sched["id"])})
    assert doc is not None and doc["next_run_at"] > await db_now(db)


async def test_missed_ticks_create_one_catch_up_job_not_one_per_tick(api: AsyncClient, db: Db) -> None:
    sched = await make_schedule(api)
    await make_due(db, sched["id"], timedelta(hours=2))  # ~120 ticks missed while "down"
    await asyncio.gather(fire_due(db), fire_due(db), fire_due(db))
    jobs = [j async for j in db["jobs"].find({"schedule_id": ObjectId(sched["id"])})]
    assert len(jobs) == 1
    now = await db_now(db)
    assert now - jobs[0]["schedule_tick"] < timedelta(minutes=1)  # the catch-up is for the latest tick
    assert await fire_due(db) == []  # nothing more until the next real tick


async def test_disabled_or_deleted_schedule_does_not_fire(api: AsyncClient, db: Db) -> None:
    off = await make_schedule(api, enabled=False)
    gone = await make_schedule(api)
    await make_due(db, off["id"], timedelta(minutes=5))
    await make_due(db, gone["id"], timedelta(minutes=5))
    assert (await api.delete(f"/schedules/{gone['id']}", headers=auth(ALPHA_KEY))).status_code == 204
    assert await fire_due(db) == []


async def test_three_real_worker_loops_create_one_job_per_tick_and_run_it(
    api: AsyncClient, db: Db, settings: Settings
) -> None:
    s = fast(settings, cron_poll_seconds=0.05)
    sched = await make_schedule(api)
    await make_due(db, sched["id"], timedelta(seconds=1))
    async with running_worker(db, s, "w1"), running_worker(db, s, "w2"), running_worker(db, s, "w3"):
        await wait_until(lambda: db["jobs"].find_one({"schedule_id": ObjectId(sched["id"]), "status": "succeeded"}),
                         timeout=10)
        await asyncio.sleep(0.3)  # let all three loops make more passes
    assert await db["jobs"].count_documents({"schedule_id": ObjectId(sched["id"])}) == 1


@pytest.mark.parametrize("cron", ["not a cron", "* * * *", "* * * * * *", "61 * * * *"])
async def test_invalid_cron_is_422(api: AsyncClient, cron: str) -> None:
    r = await api.post("/schedules", json={"cron": cron, "job_template": {"type": "echo"}}, headers=auth(ALPHA_KEY))
    assert r.status_code == 422
    assert "cron" in r.json()["error"]["message"]


async def test_schedules_are_tenant_isolated(api: AsyncClient) -> None:
    sched = await make_schedule(api, key=ALPHA_KEY)
    assert (await api.get("/schedules", headers=auth(BETA_KEY))).json() == []
    assert (await api.delete(f"/schedules/{sched['id']}", headers=auth(BETA_KEY))).status_code == 404
    assert (await api.patch(f"/schedules/{sched['id']}", json={"enabled": False},
                            headers=auth(BETA_KEY))).status_code == 404
    mine = (await api.get("/schedules", headers=auth(ALPHA_KEY))).json()
    assert [s["id"] for s in mine] == [sched["id"]]


async def test_schedule_can_be_switched_off_and_on(api: AsyncClient) -> None:
    sched = await make_schedule(api)
    off = await api.patch(f"/schedules/{sched['id']}", json={"enabled": False}, headers=auth(ALPHA_KEY))
    assert off.status_code == 200 and off.json()["enabled"] is False
    on = await api.patch(f"/schedules/{sched['id']}", json={"enabled": True}, headers=auth(ALPHA_KEY))
    assert on.json()["enabled"] is True
