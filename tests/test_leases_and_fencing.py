"""5.1 lease expiry and 5.2 fencing tokens (zombie worker)."""

from __future__ import annotations

import asyncio
from typing import Any

from scheduler.config import Settings
from scheduler.core import leases
from scheduler.core.leases import LeaseLost, claim_next
from scheduler.core.reaper import reap_expired
from scheduler.db import Db, db_now
from tests.conftest import fast, get_doc, insert_jobs, wait_until


async def test_lease_expiry_job_is_reclaimed_after_the_lease_ends_and_not_before(db: Db, settings: Settings) -> None:
    s = fast(settings, lease_seconds=1.0, backoff_base_seconds=0.0)
    [job_id] = await insert_jobs(db, "tenant-alpha", 1)
    first = await claim_next(db, "w-a", s)
    assert first is not None and first["fence"] == 1

    # Before the lease ends (by DB time): nothing to reap, nothing to claim.
    assert await reap_expired(db, await db_now(db), s) == []
    assert await claim_next(db, "w-b", s) is None

    async def reclaimed() -> dict[str, Any] | None:
        now = await db_now(db)
        reaped = await reap_expired(db, now, s)
        if reaped:
            assert now > first["lease_until"], "reaped before the lease ended"
            return await claim_next(db, "w-b", s)
        return None

    second = await wait_until(reclaimed, timeout=5)
    assert second["_id"] == job_id
    assert second["fence"] == 2 and second["attempts"] == 2 and second["worker_id"] == "w-b"
    assert second["errors"][-1]["message"].startswith("lease expired")


async def test_heartbeat_keeps_the_lease_alive_past_its_original_end(db: Db, settings: Settings) -> None:
    s = fast(settings, lease_seconds=0.6)
    await insert_jobs(db, "tenant-alpha", 1)
    job = await claim_next(db, "w-a", s)
    assert job is not None
    for _ in range(4):  # 4 x 0.2s = 0.8s > one lease
        await asyncio.sleep(0.2)
        assert await leases.heartbeat(db, job["_id"], 1, s) == "running"
    assert await reap_expired(db, await db_now(db), s) == []
    assert (await get_doc(db, job["_id"]))["status"] == "running"


async def test_fencing_zombie_worker_heartbeat_success_and_failure_are_all_rejected(db: Db, settings: Settings) -> None:
    """The brief's case: A (token 1) freezes past its lease, B (token 2) finishes, A wakes up late."""
    s = fast(settings, lease_seconds=0.5, backoff_base_seconds=0.0)
    [job_id] = await insert_jobs(db, "tenant-alpha", 1)
    a = await claim_next(db, "w-a", s)
    assert a is not None and a["fence"] == 1

    # A is frozen. Its lease runs out; any live worker reaps it, then B claims it.
    async def b_claims() -> dict[str, Any] | None:
        await reap_expired(db, await db_now(db), s)
        return await claim_next(db, "w-b", s)

    b = await wait_until(b_claims, timeout=5)
    assert b["fence"] == 2
    assert await leases.complete_success(db, job_id, 2, {"by": "B"}) is not None

    # A wakes up and tries every kind of write with token 1.
    try:
        await leases.heartbeat(db, job_id, 1, s)
        raise AssertionError("zombie heartbeat was accepted")
    except LeaseLost:
        pass
    assert await leases.complete_success(db, job_id, 1, {"by": "A"}) is None
    assert await leases.record_failure(db, job_id, 1, "A failed", s) is None
    assert await leases.release(db, job_id, 1) is None

    doc = await get_doc(db, job_id)
    assert doc["status"] == "succeeded"
    assert doc["result"] == {"by": "B"}
    assert doc["fence"] == 2


async def test_expired_lease_cannot_write_even_before_anyone_reclaims_it(db: Db, settings: Settings) -> None:
    """Kartik's fix: token still matches and nobody reclaimed the job, but the lease is over."""
    s = fast(settings, lease_seconds=0.3)
    [job_id] = await insert_jobs(db, "tenant-alpha", 1)
    a = await claim_next(db, "w-a", s)
    assert a is not None

    async def expired() -> bool:
        return await db_now(db) > a["lease_until"]

    await wait_until(expired, timeout=5)
    assert await leases.complete_success(db, job_id, 1, "late") is None
    assert await leases.record_failure(db, job_id, 1, "late", s) is None
    try:
        await leases.heartbeat(db, job_id, 1, s)
        raise AssertionError("heartbeat on an expired lease was accepted")
    except LeaseLost:
        pass
    doc = await get_doc(db, job_id)
    assert doc["status"] == "running" and doc["fence"] == 1 and doc["result"] is None


async def test_fence_only_grows_across_retries(db: Db, settings: Settings) -> None:
    s = fast(settings, backoff_base_seconds=0.0, backoff_cap_seconds=0.0)
    [job_id] = await insert_jobs(db, "tenant-alpha", 1, max_attempts=3)
    seen = []
    for _ in range(3):
        job = await wait_until(lambda: claim_next(db, "w", s), timeout=5)
        seen.append(job["fence"])
        await leases.record_failure(db, job_id, job["fence"], "boom", s)
    assert seen == [1, 2, 3]
    assert (await get_doc(db, job_id))["status"] == "dead"
