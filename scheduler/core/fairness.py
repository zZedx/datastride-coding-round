"""Weighted fair scheduling across tenants: virtual time (stride scheduling / start-time fair queueing).

State in MongoDB (shared by every worker, updated atomically):
  tenants.pass            virtual finish time of the tenant's last claimed job
  scheduler_state.vtime   global virtual time V = highest tag a tenant was picked at (only grows)

Pick: order tenants by tag = max(pass, V) (then id), try to claim from each in turn; the first with a
ready job wins. Charge: pass = max(pass, V) + STRIDE / weight; V = max(V, tag the tenant was picked at).

- Shares follow weights: each claim moves a tenant forward by 1/weight, so to stay level a weight-3
  tenant gets 3 claims for every 1 of a weight-1 tenant.
- No banked credit: an idle tenant's stale (low) pass is lifted to V before it is compared or
  charged, so it comes back level with the others instead of far ahead.
- No wasted capacity: tenants without ready jobs are skipped, never charged.
- Concurrency: both updates are single-document atomic ($max / $add in a pipeline). Two workers
  charging the same tenant at once both apply, so the accounting stays exact even if two workers
  picked from the same snapshot.
"""

from __future__ import annotations

from typing import Any

from pymongo import ReturnDocument

from scheduler.config import Settings
from scheduler.core.leases import claim_for_tenant
from scheduler.db import Db, db_now

STRIDE = 1_000_000  # integer virtual-time units per job for a weight-1 tenant


async def read_vtime(db: Db) -> int:
    doc = await db["scheduler_state"].find_one({"_id": "vtime"})
    return int(doc["value"]) if doc else 0


async def tenant_order(db: Db) -> list[dict[str, Any]]:
    """Tenants in the order the fair queue would serve them right now."""
    vtime = await read_vtime(db)
    tenants = [t async for t in db["tenants"].find({}, {"_id": 1, "pass": 1, "weight": 1})]
    for t in tenants:
        t["_vtime"] = vtime
        t["_tag"] = max(int(t.get("pass", 0)), vtime)
    tenants.sort(key=lambda t: (t["_tag"], t["_id"]))
    return tenants


async def charge(db: Db, tenant_id: str, weight: int, vtime: int, selected_tag: int) -> int:
    """Advance the tenant after a claim, and move V up to the tag the tenant was selected at.

    V moves to `selected_tag` (from the snapshot), not to the post-charge start: when several workers
    pick the same tenant from one snapshot, that tenant's start tags run ahead, and pushing V there
    would lift every other backlogged tenant to V and erase their earned position (found in testing:
    1/1/3 drifted to 35/34/30 with 3+ concurrent claimers). selected_tag is never above any backlogged
    tenant's current pass, so only idle tenants get lifted.
    """
    stride = STRIDE // max(1, weight)
    doc = await db["tenants"].find_one_and_update(
        {"_id": tenant_id},
        [
            {"$set": {"_start": {"$max": [{"$ifNull": ["$pass", 0]}, vtime]}}},
            {"$set": {"pass": {"$add": ["$_start", stride]}, "last_start": "$_start"}},
            {"$unset": "_start"},
        ],
        projection={"last_start": 1},
        return_document=ReturnDocument.AFTER,
    )
    start = int(doc["last_start"]) if doc else vtime
    await db["scheduler_state"].update_one({"_id": "vtime"}, {"$max": {"value": selected_tag}}, upsert=True)
    return start


async def claim_fair(db: Db, worker_id: str, settings: Settings) -> dict[str, Any] | None:
    now = await db_now(db)
    for tenant in await tenant_order(db):
        job = await claim_for_tenant(db, tenant["_id"], worker_id, now, settings)
        if job is not None:
            await charge(db, tenant["_id"], int(tenant.get("weight", 1)), tenant["_vtime"], tenant["_tag"])
            return job
    return None
