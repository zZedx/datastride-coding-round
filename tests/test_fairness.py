"""5.3 fair scheduling: weights 1/1/3 within 5 points over 1,000 claims; a late small tenant starts
quickly behind a huge backlog; an idle tenant gets no burst when it comes back."""

from __future__ import annotations

import asyncio
from collections import Counter
from datetime import timedelta
from typing import Any

import pytest

from scheduler.config import Settings
from scheduler.core.leases import claim_next
from scheduler.db import Db, db_now
from tests.conftest import fast, insert_jobs

IDEAL = {"tenant-alpha": 0.2, "tenant-beta": 0.2, "tenant-gamma": 0.6}


async def claim_many(db: Db, settings: Settings, total: int, claimers: int) -> list[str]:
    """Run `claimers` concurrent claim loops (like workers) until `total` claims; return tenant order."""
    order: list[str] = []

    async def loop(n: int) -> None:
        while len(order) < total:
            job = await claim_next(db, f"w{n}", settings)
            if job is None:
                return
            order.append(job["tenant_id"])

    await asyncio.gather(*(loop(n) for n in range(claimers)))
    return order[:total]


@pytest.mark.parametrize("round_no", range(5))
@pytest.mark.parametrize("claimers", [1, 3, 10])
async def test_weights_1_1_3_get_20_20_60_percent_within_5_points_over_1000_claims(
    db: Db, settings: Settings, claimers: int, round_no: int
) -> None:
    s = fast(settings, lease_seconds=300)
    for tenant in IDEAL:
        await insert_jobs(db, tenant, 1000)  # all three stay backlogged for the whole run
    order = await claim_many(db, s, 1000, claimers)
    counts = Counter(order)
    shares = {t: counts[t] / 1000 for t in IDEAL}
    for tenant, ideal in IDEAL.items():
        assert abs(shares[tenant] - ideal) <= 0.05, shares


async def test_high_priority_does_not_let_a_tenant_jump_ahead_of_others(db: Db, settings: Settings) -> None:
    s = fast(settings, lease_seconds=300)
    await insert_jobs(db, "tenant-alpha", 200, priority=9)
    await insert_jobs(db, "tenant-beta", 200, priority=0)
    order = await claim_many(db, s, 100, 1)
    assert Counter(order) == {"tenant-alpha": 50, "tenant-beta": 50}


async def test_late_small_tenant_starts_quickly_behind_a_huge_backlog(db: Db, settings: Settings) -> None:
    s = fast(settings, lease_seconds=300)
    await insert_jobs(db, "tenant-alpha", 5000)
    await claim_many(db, s, 300, 3)  # alpha has been running alone for a while
    await insert_jobs(db, "tenant-beta", 5)
    order = await claim_many(db, s, 20, 3)
    beta_positions = [i for i, t in enumerate(order) if t == "tenant-beta"]
    assert len(beta_positions) == 5, order
    assert beta_positions[0] <= 2, "first late job should start almost at once"
    assert beta_positions[-1] <= 12, "all 5 should be done after ~10 claims (1:1 weights)"


async def test_only_one_tenant_ready_uses_all_capacity(db: Db, settings: Settings) -> None:
    s = fast(settings, lease_seconds=300)
    await insert_jobs(db, "tenant-alpha", 100)
    order = await claim_many(db, s, 100, 10)
    assert Counter(order) == {"tenant-alpha": 100}


async def test_idle_tenant_gets_no_burst_advantage_when_it_returns(db: Db, settings: Settings) -> None:
    s = fast(settings, lease_seconds=300)
    await insert_jobs(db, "tenant-alpha", 2000)
    await insert_jobs(db, "tenant-gamma", 2000)
    await claim_many(db, s, 500, 3)  # beta idle the whole time; alpha+gamma advance in virtual time
    await insert_jobs(db, "tenant-beta", 1000)
    order = await claim_many(db, s, 200, 3)
    beta_share = order.count("tenant-beta") / len(order)
    # Ideal 1/(1+1+3) = 20%. Without the clamp, beta would win every claim until it caught up (~100%).
    assert 0.15 <= beta_share <= 0.25, beta_share
    assert "tenant-beta" in order[:5], "returning tenant should still start promptly"


async def test_idle_tenants_are_not_probed_on_each_claim(
    db: Db, settings: Settings, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Kartik's review: only tenants with ready jobs are tried, so idle ones cost no claim call."""
    from scheduler.core import fairness

    s = fast(settings, lease_seconds=300)
    await insert_jobs(db, "tenant-gamma", 20)
    await insert_jobs(db, "tenant-alpha", 5, run_at=(await db_now(db)) + timedelta(hours=1))  # not ready
    probed: list[str] = []
    real = fairness.claim_for_tenant

    async def counting(db_: Db, tenant_id: str, *args: Any) -> Any:
        probed.append(tenant_id)
        return await real(db_, tenant_id, *args)

    monkeypatch.setattr(fairness, "claim_for_tenant", counting)
    for _ in range(20):
        assert await claim_next(db, "w", s) is not None
    assert probed == ["tenant-gamma"] * 20


async def test_claimed_job_is_returned_even_if_the_fairness_charge_fails(
    db: Db, settings: Settings, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Kartik's review: a Mongo error in charge() after a successful claim must not strand the job."""
    from pymongo.errors import AutoReconnect

    from scheduler.core import fairness

    s = fast(settings, lease_seconds=300)
    [job_id] = await insert_jobs(db, "tenant-alpha", 1)

    async def broken_charge(*args: Any) -> int:
        raise AutoReconnect("connection lost during charge")

    monkeypatch.setattr(fairness, "charge", broken_charge)
    job = await claim_next(db, "w", s)
    assert job is not None and job["_id"] == job_id and job["status"] == "running"
