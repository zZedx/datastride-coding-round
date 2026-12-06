"""Cron schedules. The loop runs in every worker; exactly one job per due tick is guaranteed by the
unique (tenant_id, idempotency_key) index, with key "schedule:<id>:<tick>".

Missed ticks (system was down): one catch-up job for the most recent missed tick, the rest are skipped.

Order per due schedule:
  1. insert the job for the tick (a duplicate-key error means another worker already did: fine)
  2. compare-and-set next_run_at from the value we read to the next tick after now
A crash between 1 and 2 leaves next_run_at due; the next pass re-inserts (duplicate, ignored) and
advances. A crash before 1 changes nothing.
"""

from __future__ import annotations

import asyncio
import logging
import random
from datetime import datetime, timedelta
from typing import Any

from bson import ObjectId
from croniter import croniter
from pymongo.errors import DuplicateKeyError

from scheduler.config import Settings
from scheduler.core.jobs import build_job_doc
from scheduler.db import Db, db_now
from scheduler.models import JobCreate

log = logging.getLogger("cron")


def valid_cron(expr: str) -> bool:
    return len(expr.split()) == 5 and bool(croniter.is_valid(expr))


def next_tick(expr: str, after: datetime) -> datetime:
    tick: datetime = croniter(expr, after).get_next(datetime)
    return tick


def latest_tick(expr: str, now: datetime) -> datetime:
    """The most recent tick at or before `now`."""
    tick: datetime = croniter(expr, now + timedelta(seconds=1)).get_prev(datetime)
    return tick


async def fire_schedule(db: Db, schedule: dict[str, Any], now: datetime) -> ObjectId | None:
    """Create the job for this schedule's latest due tick. Returns the job id if this call created it."""
    tick = latest_tick(schedule["cron"], now)
    if tick < schedule["next_run_at"]:  # not due after all (clock moved); nothing to do
        return None
    template = JobCreate(**schedule["job_template"])
    doc = build_job_doc(schedule["tenant_id"], template, now)
    doc["idempotency_key"] = f"schedule:{schedule['_id']}:{tick.isoformat()}"
    doc["schedule_id"] = schedule["_id"]
    doc["schedule_tick"] = tick
    created: ObjectId | None = None
    try:
        await db["jobs"].insert_one(doc)
        created = doc["_id"]
        missed = tick > schedule["next_run_at"]
        log.info("schedule=%s tick=%s created job=%s%s", schedule["_id"], tick.isoformat(), created,
                 " (catch-up; earlier missed ticks skipped)" if missed else "")
    except DuplicateKeyError:
        pass  # another worker created this tick's job
    await db["schedules"].update_one(
        {"_id": schedule["_id"], "next_run_at": schedule["next_run_at"]},
        {"$set": {"next_run_at": next_tick(schedule["cron"], now), "last_tick_at": tick}},
    )
    return created


async def fire_due(db: Db, now: datetime | None = None, limit: int = 100) -> list[ObjectId]:
    now = now or await db_now(db)
    created: list[ObjectId] = []
    async for schedule in db["schedules"].find({"enabled": True, "next_run_at": {"$lte": now}}, limit=limit):
        job_id = await fire_schedule(db, schedule, now)
        if job_id is not None:
            created.append(job_id)
    return created


async def cron_loop(db: Db, settings: Settings, stop: asyncio.Event) -> None:
    """Runs next to the claim loop in every worker. Errors are logged and retried, never fatal."""
    while not stop.is_set():
        try:
            await fire_due(db)
        except Exception as exc:  # noqa: BLE001
            log.warning("cron pass failed (%s: %s); retrying", type(exc).__name__, exc)
        pause = settings.cron_poll_seconds * random.uniform(0.8, 1.2)
        try:
            await asyncio.wait_for(stop.wait(), timeout=pause)
        except TimeoutError:
            pass
