"""Claim, heartbeat and the fenced writes a worker makes.

Every write after the claim filters on FENCED(job, token): the token must match, the job must still
be running, and the lease must not have expired by the database clock. If the filter matches nothing,
the worker has lost the job and its write is dropped (LeaseLost).
"""

from __future__ import annotations

import asyncio
import logging
import random
import time
from collections.abc import Awaitable, Callable
from datetime import datetime
from typing import Any, TypeVar

from bson import ObjectId
from pymongo import ReturnDocument
from pymongo.asynchronous.client_session import AsyncClientSession
from pymongo.errors import ConnectionFailure

from scheduler.config import Settings
from scheduler.core.backoff import backoff_ms_expr
from scheduler.db import Db, db_now

log = logging.getLogger(__name__)
T = TypeVar("T")

MAX_ERRORS_KEPT = 10


class LeaseLost(Exception):
    """The worker no longer owns the job: stale token, job reclaimed/canceled, or lease expired."""


def fenced(job_id: ObjectId, fence: int, **extra: Any) -> dict[str, Any]:
    return {
        "_id": job_id,
        "fence": fence,
        "status": "running",
        "$expr": {"$gt": ["$lease_until", "$$NOW"]},
        **extra,
    }


def _lease_ms(settings: Settings) -> float:
    return settings.lease_seconds * 1000


# ---------------------------------------------------------------- claim

async def claim_for_tenant(
    db: Db, tenant_id: str, worker_id: str, now: datetime, settings: Settings
) -> dict[str, Any] | None:
    """THE claim: one atomic findOneAndUpdate. Filter + sort pick the job; the update takes it."""
    doc: dict[str, Any] | None = await db["jobs"].find_one_and_update(
        {"tenant_id": tenant_id, "status": "pending", "run_at": {"$lte": now}},
        [
            {
                "$set": {
                    "status": "running",
                    "fence": {"$add": ["$fence", 1]},
                    "attempts": {"$add": ["$attempts", 1]},
                    "lease_until": {"$add": ["$$NOW", _lease_ms(settings)]},
                    "worker_id": worker_id,
                    "started_at": "$$NOW",
                    "updated_at": "$$NOW",
                }
            }
        ],
        sort=[("priority", -1), ("run_at", 1), ("_id", 1)],
        hint="claim_order",  # pin the plan: equality, sort, range in index order
        return_document=ReturnDocument.AFTER,
    )
    return doc


async def claim_next(db: Db, worker_id: str, settings: Settings) -> dict[str, Any] | None:
    """Try tenants in fair order (see scheduler.core.fairness) until one has a ready job."""
    from scheduler.core import fairness

    return await fairness.claim_fair(db, worker_id, settings)


# ---------------------------------------------------------------- fenced writes

async def heartbeat(
    db: Db, job_id: ObjectId, fence: int, settings: Settings, session: AsyncClientSession | None = None
) -> str:
    """Extend the lease. If a cancel was requested, finish the job as canceled instead.

    Returns "running" or "canceled". Raises LeaseLost if the worker no longer owns the job.
    """
    doc = await db["jobs"].find_one_and_update(
        fenced(job_id, fence),
        [
            {
                "$set": {
                    "status": {"$cond": ["$cancel_requested", "canceled", "running"]},
                    "lease_until": {
                        "$cond": ["$cancel_requested", None, {"$add": ["$$NOW", _lease_ms(settings)]}]
                    },
                    "finished_at": {"$cond": ["$cancel_requested", "$$NOW", None]},
                    "outcome_fence": {"$cond": ["$cancel_requested", fence, "$outcome_fence"]},
                    "updated_at": "$$NOW",
                }
            }
        ],
        projection={"status": 1},
        return_document=ReturnDocument.AFTER,
        session=session,
    )
    if doc is None:
        raise LeaseLost(f"heartbeat rejected for job {job_id} fence {fence}")
    status: str = doc["status"]
    return status


async def complete_success(
    db: Db, job_id: ObjectId, fence: int, result: Any, session: AsyncClientSession | None = None
) -> dict[str, Any] | None:
    """Fenced success write. None means rejected (lease lost or cancel requested)."""
    doc: dict[str, Any] | None = await db["jobs"].find_one_and_update(
        fenced(job_id, fence, cancel_requested=False),
        [
            {
                "$set": {
                    "status": "succeeded",
                    "result": {"$literal": result},
                    "lease_until": None,
                    "finished_at": "$$NOW",
                    "outcome_fence": fence,
                    "updated_at": "$$NOW",
                }
            }
        ],
        return_document=ReturnDocument.AFTER,
        session=session,
    )
    return doc


def _error_entry(message: str, attempt: Any, worker_id: Any, fence: Any) -> dict[str, Any]:
    return {"at": "$$NOW", "attempt": attempt, "worker_id": worker_id, "fence": fence,
            "message": {"$literal": message[:2000]}}


def failure_pipeline(settings: Settings, message: str, *, permanent: bool, extra_outcome: Any = None) -> list[Any]:
    """Pipeline shared by the worker's failure write and the reaper.

    Outcome: canceled if a cancel was requested; dead if permanent or out of attempts; else pending
    with run_at = now + backoff. Appends the error and keeps the last 10.
    """
    branches: list[dict[str, Any]] = [{"case": {"$eq": ["$cancel_requested", True]}, "then": "canceled"}]
    if permanent:
        branches.append({"case": True, "then": "dead"})
    branches.append({"case": {"$gte": ["$attempts", "$max_attempts"]}, "then": "dead"})
    return [
        {"$set": {"_outcome": {"$switch": {"branches": branches, "default": "pending"}}}},
        {
            "$set": {
                "status": "$_outcome",
                "errors": {
                    "$slice": [
                        {"$concatArrays": [
                            {"$ifNull": ["$errors", []]},
                            [_error_entry(message, "$attempts", "$worker_id", "$fence")],
                        ]},
                        -MAX_ERRORS_KEPT,
                    ]
                },
                "last_failed_at": "$$NOW",
                "run_at": {
                    "$cond": [
                        {"$eq": ["$_outcome", "pending"]},
                        {"$add": ["$$NOW", backoff_ms_expr(settings)]},
                        "$run_at",
                    ]
                },
                "finished_at": {"$cond": [{"$eq": ["$_outcome", "pending"]}, None, "$$NOW"]},
                "lease_until": None,
                "updated_at": "$$NOW",
                **({"outcome_fence": extra_outcome} if extra_outcome is not None else {}),
            }
        },
        {"$unset": "_outcome"},
    ]


async def record_failure(
    db: Db, job_id: ObjectId, fence: int, message: str, settings: Settings, *, permanent: bool = False,
    session: AsyncClientSession | None = None,
) -> dict[str, Any] | None:
    """Fenced failure write. None means rejected (lease lost or cancel requested)."""
    doc: dict[str, Any] | None = await db["jobs"].find_one_and_update(
        fenced(job_id, fence, cancel_requested=False),
        failure_pipeline(settings, message, permanent=permanent, extra_outcome=fence),
        return_document=ReturnDocument.AFTER,
        session=session,
    )
    return doc


async def release(
    db: Db, job_id: ObjectId, fence: int, session: AsyncClientSession | None = None
) -> dict[str, Any] | None:
    """Give the lease back on shutdown: pending again right away (canceled if a cancel was requested)."""
    doc: dict[str, Any] | None = await db["jobs"].find_one_and_update(
        fenced(job_id, fence),
        [
            {
                "$set": {
                    "status": {"$cond": ["$cancel_requested", "canceled", "pending"]},
                    "run_at": "$$NOW",
                    "lease_until": None,
                    "finished_at": {"$cond": ["$cancel_requested", "$$NOW", None]},
                    "outcome_fence": fence,
                    "updated_at": "$$NOW",
                }
            }
        ],
        return_document=ReturnDocument.AFTER,
        session=session,
    )
    return doc


async def write_landed(db: Db, job_id: ObjectId, fence: int) -> dict[str, Any] | None:
    """After an ambiguous network error: did our earlier outcome write for this token land?"""
    doc: dict[str, Any] | None = await db["jobs"].find_one({"_id": job_id, "outcome_fence": fence})
    return doc


async def fenced_write_with_retry(
    db: Db,
    job_id: ObjectId,
    fence: int,
    write: Callable[[], Awaitable[dict[str, Any] | None]],
    give_up_at: float,
    *,
    max_delay: float = 2.0,
) -> dict[str, Any] | None:
    """Run a fenced outcome write, retrying through Mongo connection errors.

    - Returns the updated doc, or None if the write was rejected (lease lost / cancel requested).
    - After a connection error the first write may or may not have landed. If a retry then matches
      nothing, `outcome_fence == fence` tells us our own earlier write did land.
    - Gives up (returns None) once time.monotonic() passes give_up_at: by then the lease is gone.
    """
    delay = 0.1
    ambiguous = False
    while True:
        try:
            doc = await write()
            if doc is not None:
                return doc
            if ambiguous:
                return await write_landed(db, job_id, fence)
            return None
        except ConnectionFailure as exc:
            ambiguous = True
            if time.monotonic() >= give_up_at:
                log.warning("job %s fence %s: database unreachable past the lease; dropping result (%s)",
                            job_id, fence, type(exc).__name__)
                return None
            log.warning("job %s fence %s: write failed (%s); retrying in %.2fs",
                        job_id, fence, type(exc).__name__, delay)
            await asyncio.sleep(delay + random.uniform(0, delay / 2))
            delay = min(max_delay, delay * 2)


async def now_or_none(db: Db) -> datetime | None:
    try:
        return await db_now(db)
    except ConnectionFailure:
        return None
