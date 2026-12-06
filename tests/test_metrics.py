"""Bonus (section 11): GET /metrics for the caller's tenant, computed from MongoDB."""

from __future__ import annotations

from datetime import timedelta

from httpx import AsyncClient

from scheduler.config import Settings
from scheduler.core.leases import claim_next
from scheduler.core.reaper import LEASE_EXPIRED
from scheduler.db import Db, db_now
from tests.conftest import ALPHA_KEY, BETA_KEY, auth, fast, force_fields, insert_jobs


async def test_metrics_report_queue_running_claims_retries_expiries_and_wait(
    api: AsyncClient, db: Db, settings: Settings
) -> None:
    s = fast(settings, lease_seconds=300)
    now = await db_now(db)
    await insert_jobs(db, "tenant-alpha", 3, run_at=now - timedelta(seconds=10))  # ready, waited ~10s
    await insert_jobs(db, "tenant-alpha", 2, run_at=now + timedelta(hours=1))      # delayed
    [blocked] = await insert_jobs(db, "tenant-alpha", 1, status="blocked")
    [retried] = await insert_jobs(db, "tenant-alpha", 1, status="succeeded", attempts=3,
                                  errors=[{"at": now, "attempt": 1, "worker_id": "w", "fence": 1, "message": LEASE_EXPIRED},
                                          {"at": now, "attempt": 2, "worker_id": "w", "fence": 2, "message": "boom"}])
    await insert_jobs(db, "tenant-beta", 4)  # another tenant: must not show up
    claimed = await claim_next(db, "w", s)
    assert claimed is not None and claimed["tenant_id"] == "tenant-alpha"

    m = (await api.get("/metrics", headers=auth(ALPHA_KEY))).json()
    assert m["queue_depth"] == 2
    assert m["delayed"] == 2
    assert m["blocked"] == 1
    assert m["running"] == 1
    assert m["claims_last_minute"] == 1
    assert m["retry_count"] == 2
    assert m["lease_expiries"] == 1
    assert 9 <= m["avg_wait_seconds"] <= 15

    other = (await api.get("/metrics", headers=auth(BETA_KEY))).json()
    assert other["queue_depth"] == 4 and other["running"] == 0 and other["retry_count"] == 0
    assert other["avg_wait_seconds"] is None


async def test_metrics_needs_an_api_key(api: AsyncClient) -> None:
    assert (await api.get("/metrics")).status_code == 401
