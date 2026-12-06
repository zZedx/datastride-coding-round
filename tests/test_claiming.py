"""5.1 claiming: with 50 concurrent claimers and N jobs, every job is claimed exactly once, none lost."""

from __future__ import annotations

import asyncio
from collections import Counter

import pytest
from bson import ObjectId

from scheduler.config import Settings
from scheduler.core.leases import claim_next
from scheduler.db import Db
from tests.conftest import fast, insert_jobs

ROUNDS = 20
CLAIMERS = 50
JOBS = 200


@pytest.mark.parametrize("round_no", range(ROUNDS))
async def test_50_concurrent_claimers_claim_every_job_exactly_once(db: Db, settings: Settings, round_no: int) -> None:
    s = fast(settings, lease_seconds=60)
    ids = set()
    for tenant in ("tenant-alpha", "tenant-beta", "tenant-gamma"):
        ids |= set(await insert_jobs(db, tenant, JOBS // 2 if tenant != "tenant-gamma" else JOBS))

    claimed: list[ObjectId] = []
    fences: list[int] = []

    async def claimer(n: int) -> None:
        while (job := await claim_next(db, f"claimer-{n}", s)) is not None:
            claimed.append(job["_id"])
            fences.append(job["fence"])

    await asyncio.gather(*(claimer(n) for n in range(CLAIMERS)))

    dupes = [j for j, c in Counter(claimed).items() if c > 1]
    assert dupes == [], f"claimed more than once: {dupes[:5]}"
    assert set(claimed) == ids, "some jobs were never claimed"
    assert set(fences) == {1}
    assert await db["jobs"].count_documents({"status": "running", "attempts": 1}) == len(ids)
