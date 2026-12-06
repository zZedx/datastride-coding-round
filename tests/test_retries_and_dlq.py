"""5.4 retries, backoff with jitter and cap, PermanentError, dead-letter queue and replay."""

from __future__ import annotations

from httpx import AsyncClient

from scheduler.config import Settings
from scheduler.core import leases
from scheduler.core.backoff import backoff_bounds
from scheduler.core.leases import claim_next
from scheduler.db import Db
from tests.conftest import ALPHA_KEY, auth, create_job, fast, get_doc, insert_jobs, running_worker, wait_until


async def test_retry_delays_double_and_stay_inside_jitter_range_and_cap(db: Db, settings: Settings) -> None:
    # Real defaults (base 2s, cap 300s) scaled down: base 2s, cap 5s so attempt 3+ hits the cap.
    s = fast(settings, backoff_base_seconds=2.0, backoff_cap_seconds=5.0, backoff_jitter_min=0.5)
    delays: dict[int, list[float]] = {}
    for _ in range(30):
        # One job at a time: earlier jobs wait out their (long) backoff, so only this one is ready.
        [job_id] = await insert_jobs(db, "tenant-alpha", 1, max_attempts=5)
        for attempt in range(1, 5):
            await db["jobs"].update_one({"_id": job_id}, [{"$set": {"run_at": "$$NOW"}}])  # skip the wait
            job = await claim_next(db, "w", s)
            assert job is not None and job["_id"] == job_id and job["attempts"] == attempt
            doc = await leases.record_failure(db, job_id, job["fence"], f"fail {attempt}", s)
            assert doc is not None and doc["status"] == "pending"
            delay = (doc["run_at"] - doc["last_failed_at"]).total_seconds()
            lo, hi = backoff_bounds(attempt, s)
            assert lo - 0.002 <= delay <= hi + 0.002, (attempt, delay, lo, hi)
            delays.setdefault(attempt, []).append(delay)
    assert max(delays[1]) <= 2.0 and max(delays[2]) <= 4.0
    assert max(delays[3]) <= 5.0 and max(delays[4]) <= 5.0  # capped (8s and 16s without the cap)
    assert len({round(d, 3) for d in delays[2]}) > 5, "no jitter: every delay is the same"


async def test_permanent_error_skips_retries_and_goes_to_dlq(db: Db, settings: Settings) -> None:
    s = fast(settings)
    [job_id] = await insert_jobs(db, "tenant-alpha", 1, type="fail", payload={"permanent": True}, max_attempts=5)
    async with running_worker(db, s, "w-perm"):
        doc = await wait_until(lambda: db["jobs"].find_one({"_id": job_id, "status": "dead"}), timeout=10)
    assert doc["attempts"] == 1
    assert len(doc["errors"]) == 1 and doc["errors"][0]["message"].startswith("PermanentError")


async def test_job_out_of_attempts_is_dead_with_error_history_then_replay_runs_again(
    api: AsyncClient, db: Db, settings: Settings
) -> None:
    s = fast(settings)
    job = await create_job(api, ALPHA_KEY, type="fail", max_attempts=3, payload={"message": "always"})
    async with running_worker(db, s, "w-dlq"):
        dead = await wait_until(lambda: db["jobs"].find_one({"status": "dead"}), timeout=15)
        assert dead["attempts"] == 3 and dead["fence"] == 3
        history = dead["errors"]
        assert [e["attempt"] for e in history] == [1, 2, 3]
        assert all(e["worker_id"] == "w-dlq" and e["message"] == "RuntimeError: always" and e["at"] for e in history)

        dlq = (await api.get("/dlq", headers=auth(ALPHA_KEY))).json()["items"]
        assert [j["id"] for j in dlq] == [job["id"]]

        first = await api.post(f"/dlq/{job['id']}/replay", headers=auth(ALPHA_KEY))
        second = await api.post(f"/dlq/{job['id']}/replay", headers=auth(ALPHA_KEY))
        assert first.status_code == 200 and first.json()["attempts"] == 0
        assert second.status_code == 409  # safe to repeat: no extra work

        again = await wait_until(
            lambda: db["jobs"].find_one({"status": "dead", "fence": 6}), timeout=15
        )
    assert again["attempts"] == 3
    assert [e["fence"] for e in again["errors"]] == [1, 2, 3, 4, 5, 6]  # history kept, token kept growing
    assert await db["jobs"].count_documents({}) == 1


async def test_flaky_and_echo_jobs_succeed_through_the_worker(db: Db, settings: Settings) -> None:
    s = fast(settings)
    echo_ids = await insert_jobs(db, "tenant-alpha", 5, type="echo", payload={"hello": "world"})
    flaky_ids = await insert_jobs(db, "tenant-beta", 5, type="flaky", payload={"failure_rate": 0.5}, max_attempts=10)
    async with running_worker(db, s, "w-ok"):
        await wait_until(lambda: _count_done(db, 10), timeout=20)
    for job_id in echo_ids:
        assert (await get_doc(db, job_id))["result"] == {"hello": "world"}
    for job_id in flaky_ids:
        assert (await get_doc(db, job_id))["result"] == {"ok": True}


async def _count_done(db: Db, n: int) -> bool:
    return await db["jobs"].count_documents({"status": "succeeded"}) == n
