"""4.6 cancel of a running job; the reaper vs cancel race; fenced writes through a dropped connection;
worker loop surviving a database outage."""

from __future__ import annotations

import asyncio
import time
from typing import Any

import pytest
from httpx import AsyncClient
from pymongo.errors import AutoReconnect

from scheduler.config import Settings
from scheduler.core import leases
from scheduler.core.leases import claim_next, fenced_write_with_retry
from scheduler.core.reaper import reap_one
from scheduler.db import Db, db_now, make_client
from scheduler.worker.runner import Worker
from tests.conftest import ALPHA_KEY, auth, create_job, fast, get_doc, insert_jobs, running_worker, wait_until


async def test_cancel_running_job_stops_worker_and_rejects_its_later_writes(
    api: AsyncClient, db: Db, settings: Settings
) -> None:
    s = fast(settings, lease_seconds=1.0, heartbeat_seconds=0.2)
    job = await create_job(api, ALPHA_KEY, type="sleep", payload={"seconds": 30})
    async with running_worker(db, s, "w-cancel"):
        running = await wait_until(lambda: db["jobs"].find_one({"status": "running"}), timeout=5)
        r = await api.post(f"/jobs/{job['id']}/cancel", headers=auth(ALPHA_KEY))
        assert r.status_code == 202 and r.json()["cancel_requested"] is True
        # The worker sees it at its next heartbeat and the job ends as canceled.
        doc = await wait_until(lambda: db["jobs"].find_one({"status": "canceled"}), timeout=5)
    assert doc["finished_at"] is not None
    # Any write the worker might still try with its token is rejected.
    fence = running["fence"]
    assert await leases.complete_success(db, running["_id"], fence, "late") is None
    assert await leases.record_failure(db, running["_id"], fence, "late", s) is None
    assert (await get_doc(db, running["_id"]))["status"] == "canceled"


async def test_success_write_after_cancel_request_is_rejected_and_job_ends_canceled(db: Db, settings: Settings) -> None:
    s = fast(settings, lease_seconds=30)
    [job_id] = await insert_jobs(db, "tenant-alpha", 1)
    job = await claim_next(db, "w", s)
    assert job is not None
    await db["jobs"].update_one({"_id": job_id}, {"$set": {"cancel_requested": True}})
    assert await leases.complete_success(db, job_id, job["fence"], "done") is None
    assert await leases.heartbeat(db, job_id, job["fence"], s) == "canceled"
    doc = await get_doc(db, job_id)
    assert doc["status"] == "canceled" and doc["result"] is None


@pytest.mark.parametrize("round_no", range(20))
async def test_cancel_racing_the_reaper_is_never_lost(api: AsyncClient, db: Db, settings: Settings, round_no: int) -> None:
    """Kartik's fix: the reaper decides pending/dead/canceled in the same update that reads cancel_requested."""
    s = fast(settings, lease_seconds=0.05, backoff_base_seconds=5.0)
    job = await create_job(api, ALPHA_KEY)
    claimed = await claim_next(db, "w", s)
    assert claimed is not None
    await asyncio.sleep(0.08)  # lease is over; nobody heartbeats
    now = await db_now(db)
    cancel, _ = await asyncio.gather(
        api.post(f"/jobs/{job['id']}/cancel", headers=auth(ALPHA_KEY)), reap_one(db, now, s)
    )
    assert cancel.status_code in (200, 202)
    doc = await get_doc(db, claimed["_id"])
    if doc["status"] == "running":  # cancel landed first as cancel_requested, reaper not yet run
        await reap_one(db, await db_now(db), s)
        doc = await get_doc(db, claimed["_id"])
    assert doc["status"] == "canceled", doc["status"]


async def test_fenced_write_retries_through_a_dropped_connection_without_double_write(db: Db, settings: Settings) -> None:
    """Kartik's fix: Mongo blips while saving the result. Case 1: the write landed but the reply was lost."""
    s = fast(settings, lease_seconds=30)
    [job_id] = await insert_jobs(db, "tenant-alpha", 1)
    job = await claim_next(db, "w", s)
    assert job is not None
    calls = 0

    async def write_then_lose_reply() -> dict[str, Any] | None:
        nonlocal calls
        calls += 1
        doc = await leases.complete_success(db, job_id, job["fence"], {"n": calls})
        if calls == 1:
            raise AutoReconnect("connection reset after the write was applied")
        return doc

    doc = await fenced_write_with_retry(db, job_id, job["fence"], write_then_lose_reply, time.monotonic() + 10)
    assert doc is not None and doc["status"] == "succeeded"
    assert doc["result"] == {"n": 1}, "result was written twice"
    assert calls == 2


async def test_fenced_write_retries_while_database_is_briefly_down(db: Db, settings: Settings) -> None:
    """Case 2: the first two writes never reach Mongo; the third one lands."""
    s = fast(settings, lease_seconds=30)
    [job_id] = await insert_jobs(db, "tenant-alpha", 1)
    job = await claim_next(db, "w", s)
    assert job is not None
    calls = 0

    async def down_then_up() -> dict[str, Any] | None:
        nonlocal calls
        calls += 1
        if calls < 3:
            raise AutoReconnect("database unreachable")
        return await leases.complete_success(db, job_id, job["fence"], "ok")

    doc = await fenced_write_with_retry(db, job_id, job["fence"], down_then_up, time.monotonic() + 10)
    assert doc is not None and doc["result"] == "ok" and calls == 3


async def test_fenced_write_gives_up_once_the_lease_must_be_gone(db: Db, settings: Settings) -> None:
    [job_id] = await insert_jobs(db, "tenant-alpha", 1)

    async def always_down() -> dict[str, Any] | None:
        raise AutoReconnect("database unreachable")

    doc = await fenced_write_with_retry(db, job_id, 1, always_down, time.monotonic() + 0.3)
    assert doc is None


async def test_worker_loop_survives_database_outage_without_crashing(settings: Settings) -> None:
    """7: the worker keeps retrying instead of exiting while Mongo is unreachable."""
    down = settings.model_copy(update={"mongo_uri": "mongodb://127.0.0.1:1/?directConnection=true",
                                       "mongo_server_selection_timeout_ms": 100, "worker_id": "w-down"})
    client = make_client(down)
    try:
        worker = Worker(client[down.mongo_db], down)
        stop = asyncio.Event()
        task = asyncio.create_task(worker.run(stop))
        await asyncio.sleep(1.0)
        assert not task.done(), "worker loop exited while the database was down"
        stop.set()
        await asyncio.wait_for(task, timeout=10)
    finally:
        await client.close()


async def test_timeout_seconds_fails_a_hanging_handler(db: Db, settings: Settings) -> None:
    s = fast(settings, backoff_base_seconds=5.0)
    [job_id] = await insert_jobs(db, "tenant-alpha", 1, type="sleep", payload={"seconds": 60}, timeout_seconds=1)
    async with running_worker(db, s, "w-timeout"):
        doc = await wait_until(lambda: db["jobs"].find_one({"_id": job_id, "status": "pending", "attempts": 1}),
                               timeout=6)
    assert "timed out after 1s" in doc["errors"][-1]["message"]


async def test_worker_loop_survives_an_unexpected_error_in_execute_and_retries_the_job(
    db: Db, settings: Settings
) -> None:
    """Kartik's review: a non-connection error (bug, OperationFailure) inside execute must not kill the
    worker; the run is recorded as a failed attempt at once instead of waiting for the lease."""
    s = fast(settings, lease_seconds=30).model_copy(update={"worker_id": "w-bug"})
    first, second = await insert_jobs(db, "tenant-alpha", 2)
    calls = 0

    class BuggyOnce(Worker):
        async def execute(self, job: dict[str, Any], stop: asyncio.Event, lease: Any) -> str:
            nonlocal calls
            calls += 1
            if calls == 1:
                raise RuntimeError("bug in execute")
            return await super().execute(job, stop, lease)

    stop = asyncio.Event()
    task = asyncio.create_task(BuggyOnce(db, s).run(stop))
    try:
        await wait_until(lambda: _count(db, "succeeded", 2), timeout=10)
    finally:
        stop.set()
        await asyncio.wait_for(task, timeout=10)
    assert calls >= 3  # the loop kept going after the error
    attempts = sorted([(await get_doc(db, i))["attempts"] for i in (first, second)])
    assert attempts == [1, 2]  # the crashed run counted one attempt, then the job was retried


async def _count(db: Db, status: str, n: int) -> bool:
    return await db["jobs"].count_documents({"status": status}) == n


async def test_job_that_keeps_breaking_the_worker_ends_dead_not_looping_forever(db: Db, settings: Settings) -> None:
    """Kartik's review: the crash path must respect max_attempts like the reaper does."""
    s = fast(settings, lease_seconds=30).model_copy(update={"worker_id": "w-poison"})
    [job_id] = await insert_jobs(db, "tenant-alpha", 1, max_attempts=3)

    class AlwaysBroken(Worker):
        async def execute(self, job: dict[str, Any], stop: asyncio.Event, lease: Any) -> str:
            raise RuntimeError("worker bug on this job")

    stop = asyncio.Event()
    task = asyncio.create_task(AlwaysBroken(db, s).run(stop, with_cron=False))
    try:
        doc = await wait_until(lambda: db["jobs"].find_one({"_id": job_id, "status": "dead"}), timeout=10)
    finally:
        stop.set()
        await asyncio.wait_for(task, timeout=10)
    assert doc["attempts"] == 3
    assert [e["message"] for e in doc["errors"]] == ["worker error: RuntimeError: worker bug on this job"] * 3
