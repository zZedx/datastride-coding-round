"""Reclaim expired leases. Runs inside every worker's loop, so no separate cleanup process is needed.

One findOneAndUpdate per expired job and no read before it. The pipeline picks the outcome in the
same write: canceled (cancel was requested) / dead (no attempts left) / pending with backoff.
"""

from __future__ import annotations

from datetime import datetime
from typing import Any

from pymongo import ReturnDocument

from scheduler.config import Settings
from scheduler.core.leases import failure_pipeline
from scheduler.db import Db

LEASE_EXPIRED = "lease expired (worker died, froze or lost the database)"


async def reap_one(db: Db, now: datetime, settings: Settings) -> dict[str, Any] | None:
    doc: dict[str, Any] | None = await db["jobs"].find_one_and_update(
        {"status": "running", "lease_until": {"$lt": now}},
        failure_pipeline(settings, LEASE_EXPIRED, permanent=False),
        return_document=ReturnDocument.AFTER,
    )
    return doc


async def reap_expired(db: Db, now: datetime, settings: Settings, limit: int = 50) -> list[dict[str, Any]]:
    reaped: list[dict[str, Any]] = []
    for _ in range(limit):
        doc = await reap_one(db, now, settings)
        if doc is None:
            break
        reaped.append(doc)
    return reaped
