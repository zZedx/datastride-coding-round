"""Which tenant to claim from next. M3: plain tenant order; M4 replaces this with virtual time."""

from __future__ import annotations

from typing import Any

from scheduler.config import Settings
from scheduler.core.leases import claim_for_tenant
from scheduler.db import Db, db_now


async def claim_fair(db: Db, worker_id: str, settings: Settings) -> dict[str, Any] | None:
    now = await db_now(db)
    async for tenant in db["tenants"].find({}, {"_id": 1}, sort=[("_id", 1)]):
        job = await claim_for_tenant(db, tenant["_id"], worker_id, now, settings)
        if job is not None:
            return job
    return None
