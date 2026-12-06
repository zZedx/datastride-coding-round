"""MongoDB client, server time, indexes, and connection retry."""

from __future__ import annotations

import asyncio
import logging
import random
from datetime import UTC, datetime

from pymongo import ASCENDING, DESCENDING, AsyncMongoClient
from pymongo.asynchronous.database import AsyncDatabase
from pymongo.errors import ConnectionFailure, PyMongoError

from scheduler.config import Settings

log = logging.getLogger(__name__)

Db = AsyncDatabase


def make_client(settings: Settings) -> AsyncMongoClient:
    # tz_aware: every datetime comes back as an aware UTC value.
    return AsyncMongoClient(
        settings.mongo_uri,
        tz_aware=True,
        serverSelectionTimeoutMS=settings.mongo_server_selection_timeout_ms,
        retryWrites=True,
    )


async def wait_for_mongo(client: AsyncMongoClient, max_delay: float = 5.0) -> None:
    """Block until Mongo answers a ping. Retries forever with capped backoff."""
    delay = 0.2
    while True:
        try:
            await client.admin.command("ping")
            return
        except PyMongoError as exc:
            log.warning("mongo not reachable yet (%s); retrying in %.1fs", type(exc).__name__, delay)
            await asyncio.sleep(delay + random.uniform(0, delay / 2))
            delay = min(max_delay, delay * 2)


async def db_now(db: Db) -> datetime:
    """The database server's clock. The only "now" used for lease and run-time decisions."""
    # db.command() decodes with default codec options (naive datetimes), not the client's tz_aware.
    reply = await db.command("hello", codec_options=db.codec_options)
    now: datetime = reply["localTime"]
    return now if now.tzinfo is not None else now.replace(tzinfo=UTC)


async def ping(db: Db) -> bool:
    try:
        await db.command("ping")
        return True
    except (ConnectionFailure, PyMongoError):
        return False


async def ensure_indexes(db: Db) -> None:
    """Idempotent. Each index names the query it serves (see ARCHITECTURE.md)."""
    jobs = db["jobs"]
    # The claim: equality on tenant + status, sort on priority then run_at, range on run_at.
    await jobs.create_index(
        [("tenant_id", ASCENDING), ("status", ASCENDING), ("priority", DESCENDING),
         ("run_at", ASCENDING), ("_id", ASCENDING)],
        name="claim_order",
    )
    # Expired-lease reclaim: only running jobs are in this index.
    await jobs.create_index(
        [("lease_until", ASCENDING)],
        name="running_lease",
        partialFilterExpression={"status": "running"},
    )
    # Children of a job (multikey on the parents array).
    await jobs.create_index([("parents", ASCENDING)], name="children_by_parent")
    # Idempotency-Key: one job per (tenant, key).
    await jobs.create_index(
        [("tenant_id", ASCENDING), ("idempotency_key", ASCENDING)],
        name="idempotency",
        unique=True,
        partialFilterExpression={"idempotency_key": {"$type": "string"}},
    )
    # Listing with cursor pagination (newest first), with or without a status filter.
    await jobs.create_index([("tenant_id", ASCENDING), ("_id", DESCENDING)], name="list_all")
    await jobs.create_index(
        [("tenant_id", ASCENDING), ("status", ASCENDING), ("_id", DESCENDING)],
        name="list_by_status",
    )

    # Listing filtered by type (with or without status).
    await jobs.create_index(
        [("tenant_id", ASCENDING), ("type", ASCENDING), ("_id", DESCENDING)], name="list_by_type"
    )
    await jobs.create_index(
        [("tenant_id", ASCENDING), ("status", ASCENDING), ("type", ASCENDING), ("_id", DESCENDING)],
        name="list_by_status_type",
    )
    # Which tenants have a ready job right now: DISTINCT_SCAN skips from tenant to tenant.
    await jobs.create_index(
        [("status", ASCENDING), ("tenant_id", ASCENDING), ("run_at", ASCENDING)], name="ready_tenants"
    )

    await db["tenants"].create_index([("api_key_hash", ASCENDING)], name="api_key", unique=True)
    await db["schedules"].create_index(
        [("enabled", ASCENDING), ("next_run_at", ASCENDING)], name="due_schedules"
    )
    await db["schedules"].create_index(
        [("tenant_id", ASCENDING), ("_id", DESCENDING)], name="schedules_by_tenant"
    )
