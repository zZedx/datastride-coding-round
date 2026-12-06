"""Reclaim expired leases. Runs inside every worker's loop, so no separate cleanup process is needed.

One findOneAndUpdate per expired job and no read before it. The pipeline picks the outcome in the
same write: canceled (cancel was requested) / dead (no attempts left) / pending with backoff.
It is the first operation of a transaction that also applies the outcome to the job's children
(cascade cancel / hold / continue), so a job reaped to dead or canceled never strands its children.
"""

from __future__ import annotations

from datetime import datetime
from typing import Any

from pymongo import ReturnDocument
from pymongo.asynchronous.client_session import AsyncClientSession

from scheduler.config import Settings
from scheduler.core.dag import after_terminal
from scheduler.core.finish import in_txn
from scheduler.core.leases import failure_pipeline
from scheduler.db import Db

LEASE_EXPIRED = "lease expired (worker died, froze or lost the database)"


async def reap_one(db: Db, now: datetime, settings: Settings) -> dict[str, Any] | None:
    async def cb(session: AsyncClientSession) -> dict[str, Any] | None:
        doc: dict[str, Any] | None = await db["jobs"].find_one_and_update(
            {"status": "running", "lease_until": {"$lt": now}},
            failure_pipeline(settings, LEASE_EXPIRED, permanent=False),
            return_document=ReturnDocument.AFTER,
            hint="running_lease",  # pin the plan; `ready_tenants` also starts with status
            session=session,
        )
        await after_terminal(db, doc, session)
        return doc

    return await in_txn(db, cb)


async def reap_expired(db: Db, now: datetime, settings: Settings, limit: int = 50) -> list[dict[str, Any]]:
    reaped: list[dict[str, Any]] = []
    for _ in range(limit):
        doc = await reap_one(db, now, settings)
        if doc is None:
            break
        reaped.append(doc)
    return reaped
