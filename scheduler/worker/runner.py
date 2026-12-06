"""The worker loop: reap expired leases, claim, run the handler with a heartbeat, record the outcome."""

from __future__ import annotations

import asyncio
import logging
import random
import time
from dataclasses import dataclass
from typing import Any

from bson import ObjectId
from pymongo.errors import ConnectionFailure, PyMongoError

from scheduler.config import Settings
from scheduler.core import finish, leases
from scheduler.core.leases import LeaseLost
from scheduler.core.cron import cron_loop
from scheduler.core.reaper import reap_expired
from scheduler.db import Db, db_now
from scheduler.worker.handlers import HANDLERS, Handler, PermanentError

log = logging.getLogger("worker")


@dataclass
class LeaseClock:
    """Monotonic estimate of when our lease ends. Never compared with database times."""

    deadline: float


class Worker:
    def __init__(self, db: Db, settings: Settings, handlers: dict[str, Handler] | None = None) -> None:
        self.db = db
        self.settings = settings
        self.worker_id = settings.worker_id
        self.handlers = handlers or HANDLERS

    # ------------------------------------------------------------ main loop

    async def run(self, stop: asyncio.Event, *, with_cron: bool = True) -> None:
        cron = asyncio.create_task(cron_loop(self.db, self.settings, stop)) if with_cron else None
        try:
            await self._claim_loop(stop)
        finally:
            if cron is not None:
                stop.set()
                await cron

    async def _claim_loop(self, stop: asyncio.Event) -> None:
        backoff = 0.2
        while not stop.is_set():
            try:
                now = await db_now(self.db)
                for doc in await reap_expired(self.db, now, self.settings):
                    log.info("reclaimed expired lease job=%s fence=%s -> %s", doc["_id"], doc["fence"], doc["status"])
                lease_start = time.monotonic()
                job = await leases.claim_next(self.db, self.worker_id, self.settings)
                backoff = 0.2
            except Exception as exc:  # noqa: BLE001 - Mongo down, or any other error: back off and retry
                log.warning("claim loop error (%s: %s); retrying in %.1fs", type(exc).__name__, exc, backoff)
                await self._pause(stop, backoff)
                backoff = min(5.0, backoff * 2)
                continue
            if job is None:
                await self._pause(stop, random.uniform(self.settings.idle_poll_min_seconds,
                                                      self.settings.idle_poll_max_seconds))
                continue
            lease = LeaseClock(lease_start + self.settings.lease_seconds)
            try:
                await self.execute(job, stop, lease)
            except Exception as exc:  # noqa: BLE001 - a bug or unexpected DB error must not kill the worker
                log.exception("unexpected error while running job=%s fence=%s; recording a failed attempt",
                              job["_id"], job["fence"])
                await self._fail_quietly(job, lease, f"worker error: {type(exc).__name__}: {exc}")

    async def _fail_quietly(self, job: dict[str, Any], lease: LeaseClock, message: str) -> None:
        """Best effort: record the crashed run as a failed attempt now (fenced, same pipeline as the
        reaper), instead of waiting for the lease to expire. pending with backoff while attempts are
        left, dead when they run out, so a job that keeps breaking workers ends in the DLQ. Does
        nothing if the job already finished or moved on."""
        try:
            await leases.fenced_write_with_retry(
                self.db, job["_id"], job["fence"],
                lambda: finish.fail_after_worker_error(self.db, job["_id"], job["fence"], message, self.settings),
                lease.deadline)
        except Exception:  # noqa: BLE001
            log.exception("could not record the failure for job=%s; its lease will expire", job["_id"])

    @staticmethod
    async def _pause(stop: asyncio.Event, seconds: float) -> None:
        try:
            await asyncio.wait_for(stop.wait(), timeout=seconds)
        except TimeoutError:
            pass

    # ------------------------------------------------------------ one job

    async def execute(self, job: dict[str, Any], stop: asyncio.Event, lease: LeaseClock) -> str:
        job_id: ObjectId = job["_id"]
        fence: int = job["fence"]
        ctx = f"job={job_id} tenant={job['tenant_id']} fence={fence} attempt={job['attempts']}"
        log.info("claimed %s type=%s worker=%s", ctx, job["type"], self.worker_id)

        handler = self.handlers.get(job["type"])
        if handler is None:  # the API only accepts known types; guard anyway
            return await self._finish_failure(job_id, fence, lease, ctx, f"unknown job type {job['type']}", True)

        started = time.monotonic()
        task = asyncio.create_task(handler(job.get("payload")))
        beat = asyncio.create_task(self._heartbeat_loop(job_id, fence, lease))
        drain_deadline: float | None = None
        try:
            while True:
                if stop.is_set() and drain_deadline is None:
                    drain_deadline = time.monotonic() + self.settings.worker_drain_seconds
                    log.info("shutdown requested; draining %s for up to %.0fs", ctx, self.settings.worker_drain_seconds)
                remaining = job["timeout_seconds"] - (time.monotonic() - started)
                done, _ = await asyncio.wait({task, beat}, timeout=max(0.0, min(remaining, 0.25)),
                                             return_when=asyncio.FIRST_COMPLETED)
                if task in done:
                    break
                if beat in done:
                    task.cancel()
                    outcome = beat.result()
                    log.warning("stopped %s: %s; result discarded", ctx, outcome)
                    return outcome
                if time.monotonic() - started >= job["timeout_seconds"]:
                    task.cancel()
                    return await self._finish_failure(
                        job_id, fence, lease, ctx, f"timed out after {job['timeout_seconds']}s", False)
                if drain_deadline is not None and time.monotonic() >= drain_deadline:
                    task.cancel()
                    beat.cancel()
                    doc = await leases.fenced_write_with_retry(
                        self.db, job_id, fence, lambda: finish.release(self.db, job_id, fence), lease.deadline)
                    log.info("released lease for %s -> %s", ctx, doc["status"] if doc else "lost")
                    return "released"
        finally:
            beat.cancel()
            if not task.done():
                task.cancel()

        try:
            result = task.result()
        except PermanentError as exc:
            return await self._finish_failure(job_id, fence, lease, ctx, f"PermanentError: {exc}", True)
        except Exception as exc:  # noqa: BLE001 - any handler error is a failed attempt
            return await self._finish_failure(job_id, fence, lease, ctx, f"{type(exc).__name__}: {exc}", False)

        doc = await leases.fenced_write_with_retry(
            self.db, job_id, fence, lambda: finish.finish_success(self.db, job_id, fence, result), lease.deadline)
        if doc is not None:
            log.info("succeeded %s", ctx)
            return "succeeded"
        return await self._rejected(job_id, fence, ctx)

    async def _finish_failure(
        self, job_id: ObjectId, fence: int, lease: LeaseClock, ctx: str, message: str, permanent: bool
    ) -> str:
        doc = await leases.fenced_write_with_retry(
            self.db, job_id, fence,
            lambda: finish.finish_failure(self.db, job_id, fence, message, self.settings, permanent=permanent),
            lease.deadline,
        )
        if doc is not None:
            log.info("failed %s: %s -> %s", ctx, message, doc["status"])
            return str(doc["status"])
        return await self._rejected(job_id, fence, ctx)

    async def _rejected(self, job_id: ObjectId, fence: int, ctx: str) -> str:
        """Our outcome write was rejected. Either a cancel was requested (finish it via the heartbeat,
        which turns it into `canceled`), or we lost the lease (drop the result)."""
        try:
            status = await finish.heartbeat(self.db, job_id, fence, self.settings)
            if status == "canceled":
                log.info("canceled %s (cancel requested); result discarded", ctx)
                return "canceled"
        except (LeaseLost, ConnectionFailure):
            pass
        log.warning("lease lost for %s; result discarded", ctx)
        return "lease_lost"

    async def _heartbeat_loop(self, job_id: ObjectId, fence: int, lease: LeaseClock) -> str:
        """Returns only when the job must stop: "canceled" or "lease_lost"."""
        while True:
            await asyncio.sleep(self.settings.heartbeat_interval)
            sent = time.monotonic()
            try:
                status = await finish.heartbeat(self.db, job_id, fence, self.settings)
            except LeaseLost:
                return "lease_lost"
            except PyMongoError as exc:  # Mongo blip or a transient transaction error: retry next beat
                if time.monotonic() >= lease.deadline:
                    return "lease_lost"
                log.warning("heartbeat failed (%s); lease still ours for ~%.1fs",
                            type(exc).__name__, lease.deadline - time.monotonic())
                continue
            lease.deadline = sent + self.settings.lease_seconds
            if status == "canceled":
                return "canceled"
