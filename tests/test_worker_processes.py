"""Real worker processes: crash recovery (SIGKILL), SIGTERM drain/release, clock skew (+-60s via libfaketime)."""

from __future__ import annotations

import asyncio
import shutil
import signal
from datetime import timedelta

import pytest

from scheduler.config import Settings
from scheduler.core.leases import claim_next
from scheduler.db import Db, db_now
from tests.conftest import FAST_ENV, fast, get_doc, insert_jobs, start_worker_process, wait_until


async def _stop(*procs: asyncio.subprocess.Process) -> None:
    for p in procs:
        if p.returncode is None:
            p.kill()
            await p.wait()


async def test_crash_recovery_killed_worker_job_finishes_on_another_worker(db: Db) -> None:
    [job_id] = await insert_jobs(db, "tenant-alpha", 1, type="sleep", payload={"seconds": 2})
    a = await start_worker_process("w-a", **FAST_ENV)
    b = None
    try:
        await wait_until(lambda: db["jobs"].find_one({"_id": job_id, "status": "running", "worker_id": "w-a"}),
                         timeout=15)
        b = await start_worker_process("w-b", **FAST_ENV)
        a.send_signal(signal.SIGKILL)  # mid-job, no chance to clean up
        await a.wait()
        doc = await wait_until(lambda: db["jobs"].find_one({"_id": job_id, "status": "succeeded"}), timeout=20)
    finally:
        await _stop(a, *([b] if b else []))
    assert doc["worker_id"] == "w-b"
    assert doc["attempts"] == 2  # one attempt died with w-a, one succeeded on w-b
    assert doc["fence"] == 2
    assert doc["errors"][0]["worker_id"] == "w-a" and doc["errors"][0]["message"].startswith("lease expired")


async def test_sigterm_finishes_the_current_job_then_exits(db: Db) -> None:
    [job_id] = await insert_jobs(db, "tenant-alpha", 1, type="sleep", payload={"seconds": 1})
    p = await start_worker_process("w-term", **FAST_ENV, worker_drain_seconds=10)
    try:
        await wait_until(lambda: db["jobs"].find_one({"_id": job_id, "status": "running"}), timeout=15)
        p.send_signal(signal.SIGTERM)
        await asyncio.wait_for(p.wait(), timeout=15)
    finally:
        await _stop(p)
    doc = await get_doc(db, job_id)
    assert doc["status"] == "succeeded" and doc["attempts"] == 1


async def test_sigterm_gives_the_lease_back_when_the_job_outlasts_the_drain_time(db: Db) -> None:
    [job_id] = await insert_jobs(db, "tenant-alpha", 1, type="sleep", payload={"seconds": 60})
    p = await start_worker_process("w-term", **FAST_ENV, worker_drain_seconds=0.3)
    try:
        await wait_until(lambda: db["jobs"].find_one({"_id": job_id, "status": "running"}), timeout=15)
        p.send_signal(signal.SIGTERM)
        await asyncio.wait_for(p.wait(), timeout=10)
    finally:
        await _stop(p)
    doc = await get_doc(db, job_id)
    assert doc["status"] == "pending" and doc["lease_until"] is None and doc["fence"] == 1


needs_faketime = pytest.mark.skipif(shutil.which("faketime") is None, reason="libfaketime not installed")


@needs_faketime
@pytest.mark.parametrize("skew", ["+60s", "-60s"])
async def test_clock_skew_worker_follows_database_lease_times(db: Db, settings: Settings, skew: str) -> None:
    """A worker whose wall clock is 60s fast or slow (libfaketime) must not reclaim a live lease early
    (fast clock) nor wait an extra minute to reclaim an expired one (slow clock)."""
    s = fast(settings, lease_seconds=2.0)
    [job_id] = await insert_jobs(db, "tenant-alpha", 1)
    held = await claim_next(db, "holder", s)  # held by a worker that will never heartbeat
    assert held is not None
    lease_until = held["lease_until"]

    # Lease length is measured on the DB clock, regardless of who claimed.
    assert timedelta(seconds=1.9) <= lease_until - held["started_at"] <= timedelta(seconds=2.1)

    env = {**FAST_ENV, "lease_seconds": 2.0}
    p = await start_worker_process("w-skew", wrapper=["faketime", "-f", skew], **env)
    try:
        # While the lease is valid by DB time the skewed worker must leave it alone.
        while await db_now(db) < lease_until - timedelta(milliseconds=200):
            doc = await get_doc(db, job_id)
            assert doc["fence"] == 1 and doc["worker_id"] == "holder", f"reclaimed early with clock {skew}"
            await asyncio.sleep(0.1)
        # After it expires the skewed worker reclaims and runs it within a few seconds (not +60s).
        done = await wait_until(lambda: db["jobs"].find_one({"_id": job_id, "status": "succeeded"}), timeout=10)
    finally:
        await _stop(p)
    assert done["worker_id"] == "w-skew" and done["fence"] == 2
    reclaimed_at = done["errors"][0]["at"]
    assert reclaimed_at >= lease_until
    assert reclaimed_at - lease_until < timedelta(seconds=5)
