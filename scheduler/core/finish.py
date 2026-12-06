"""Terminal transitions wrapped in a transaction with their effect on child jobs.

Each function runs the fenced (or API) write and then dag.after_terminal in one transaction, so a
job is never left succeeded/dead/canceled while its children still wait for news that never comes.
with_transaction retries the whole callback on write conflicts (e.g. two parents of one child
finishing together, or a child being created while its parent finishes).
"""

from __future__ import annotations

from collections.abc import Awaitable, Callable
from typing import Any, TypeVar

from bson import ObjectId
from pymongo import ReturnDocument
from pymongo.asynchronous.client_session import AsyncClientSession

from scheduler.config import Settings
from scheduler.core import leases
from scheduler.core.dag import after_terminal
from scheduler.core.leases import LeaseLost
from scheduler.db import Db

T = TypeVar("T")


async def in_txn(db: Db, fn: Callable[[AsyncClientSession], Awaitable[T]]) -> T:
    async with db.client.start_session() as session:
        result: T = await session.with_transaction(fn)
        return result


async def finish_success(db: Db, job_id: ObjectId, fence: int, result: Any) -> dict[str, Any] | None:
    async def cb(session: AsyncClientSession) -> dict[str, Any] | None:
        doc = await leases.complete_success(db, job_id, fence, result, session=session)
        await after_terminal(db, doc, session)
        return doc

    return await in_txn(db, cb)


async def finish_failure(
    db: Db, job_id: ObjectId, fence: int, message: str, settings: Settings, *, permanent: bool
) -> dict[str, Any] | None:
    async def cb(session: AsyncClientSession) -> dict[str, Any] | None:
        doc = await leases.record_failure(db, job_id, fence, message, settings, permanent=permanent, session=session)
        await after_terminal(db, doc, session)
        return doc

    return await in_txn(db, cb)


async def heartbeat(db: Db, job_id: ObjectId, fence: int, settings: Settings) -> str:
    """leases.heartbeat in a transaction: if it turns the job into canceled, cascade too."""
    async def cb(session: AsyncClientSession) -> str:
        status = await leases.heartbeat(db, job_id, fence, settings, session=session)
        if status == "canceled":
            await after_terminal(db, {"_id": job_id, "status": "canceled"}, session)
        return status

    return await in_txn(db, cb)


async def fail_after_worker_error(
    db: Db, job_id: ObjectId, fence: int, message: str, settings: Settings
) -> dict[str, Any] | None:
    """The worker itself broke while running the job (a bug, an unexpected DB error). Record it as a
    failed attempt with the same pipeline as the reaper: canceled if a cancel was requested, dead if
    out of attempts, else pending with backoff. So a job that keeps breaking workers ends in the DLQ.
    Unlike record_failure it does not require cancel_requested=false (the pipeline handles cancel)."""
    async def cb(session: AsyncClientSession) -> dict[str, Any] | None:
        doc: dict[str, Any] | None = await db["jobs"].find_one_and_update(
            leases.fenced(job_id, fence),
            leases.failure_pipeline(settings, message, permanent=False, extra_outcome=fence),
            return_document=ReturnDocument.AFTER,
            session=session,
        )
        await after_terminal(db, doc, session)
        return doc

    return await in_txn(db, cb)


async def release(db: Db, job_id: ObjectId, fence: int) -> dict[str, Any] | None:
    async def cb(session: AsyncClientSession) -> dict[str, Any] | None:
        doc = await leases.release(db, job_id, fence, session=session)
        await after_terminal(db, doc, session)
        return doc

    return await in_txn(db, cb)


async def api_cancel_waiting(db: Db, tenant_id: str, job_id: ObjectId) -> dict[str, Any] | None:
    """API cancel of a pending/blocked job, with the cascade to its children."""
    async def cb(session: AsyncClientSession) -> dict[str, Any] | None:
        doc: dict[str, Any] | None = await db["jobs"].find_one_and_update(
            {"_id": job_id, "tenant_id": tenant_id, "status": {"$in": ["pending", "blocked"]}},
            [{"$set": {"status": "canceled", "finished_at": "$$NOW", "updated_at": "$$NOW"}}],
            return_document=ReturnDocument.AFTER,
            session=session,
        )
        await after_terminal(db, doc, session)
        return doc

    return await in_txn(db, cb)


__all__ = ["LeaseLost", "api_cancel_waiting", "fail_after_worker_error", "finish_failure", "finish_success",
           "heartbeat", "in_txn", "release"]
