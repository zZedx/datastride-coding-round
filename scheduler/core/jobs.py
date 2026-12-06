"""Job operations used by the API. Every query is scoped by tenant_id."""

from __future__ import annotations

import base64
import binascii
import hashlib
import json
from dataclasses import dataclass
from datetime import datetime, timedelta
from typing import Any

from bson import ObjectId
from bson.errors import InvalidDocument, InvalidId
from pymongo import ReturnDocument
from pymongo.errors import DuplicateKeyError

from scheduler.db import Db, db_now
from scheduler.errors import ApiError, not_found
from scheduler.models import TERMINAL_STATUSES, JobCreate, JobOut, JobStatus

MAX_CHILDREN_SHOWN = 1000


def parse_job_id(raw: str) -> ObjectId | None:
    try:
        return ObjectId(raw)
    except (InvalidId, TypeError):
        return None


def encode_cursor(last_id: ObjectId) -> str:
    return base64.urlsafe_b64encode(last_id.binary).decode("ascii").rstrip("=")


def decode_cursor(cursor: str) -> ObjectId:
    try:
        raw = base64.urlsafe_b64decode(cursor + "=" * (-len(cursor) % 4))
        return ObjectId(raw)
    except (binascii.Error, InvalidId, TypeError, ValueError) as exc:
        raise ApiError(422, "validation_error", "cursor is not valid") from exc


def request_fingerprint(body: JobCreate) -> str:
    canonical = json.dumps(body.model_dump(mode="json"), sort_keys=True, separators=(",", ":"))
    return hashlib.sha256(canonical.encode("utf-8")).hexdigest()


def to_job_out(doc: dict[str, Any], children: list[ObjectId] | None = None) -> JobOut:
    errors = doc.get("errors") or []
    return JobOut(
        id=str(doc["_id"]),
        tenant_id=doc["tenant_id"],
        type=doc["type"],
        payload=doc.get("payload"),
        priority=doc["priority"],
        status=doc["status"],
        run_at=doc["run_at"],
        attempts=doc["attempts"],
        max_attempts=doc["max_attempts"],
        timeout_seconds=doc["timeout_seconds"],
        fence=doc["fence"],
        worker_id=doc.get("worker_id"),
        lease_until=doc.get("lease_until"),
        cancel_requested=doc.get("cancel_requested", False),
        result=doc.get("result"),
        error=errors[-1]["message"] if errors else None,
        errors=errors,
        parents=[str(p) for p in doc.get("parents", [])],
        children=None if children is None else [str(c) for c in children],
        waiting_on=[str(p) for p in doc.get("waiting_on", [])],
        on_parent_failure=doc.get("on_parent_failure", "cancel"),
        canceled_by=str(doc["canceled_by"]) if doc.get("canceled_by") else None,
        created_at=doc["created_at"],
        updated_at=doc["updated_at"],
        started_at=doc.get("started_at"),
        finished_at=doc.get("finished_at"),
    )


@dataclass
class CreateResult:
    doc: dict[str, Any]
    created: bool


def build_job_doc(tenant_id: str, body: JobCreate, now: datetime) -> dict[str, Any]:
    if body.run_at is not None:
        run_at = body.run_at
    elif body.delay_seconds is not None:
        run_at = now + timedelta(seconds=body.delay_seconds)
    else:
        run_at = now
    return {
        "_id": ObjectId(),
        "tenant_id": tenant_id,
        "type": body.type,
        "payload": body.payload,
        "priority": body.priority,
        "status": JobStatus.pending.value,
        "run_at": run_at,
        "requested_run_at": run_at,
        "attempts": 0,
        "max_attempts": body.max_attempts,
        "timeout_seconds": body.timeout_seconds,
        "fence": 0,
        "lease_until": None,
        "worker_id": None,
        "cancel_requested": False,
        "result": None,
        "errors": [],
        "parents": [],
        "waiting_on": [],
        "on_parent_failure": "cancel",
        "canceled_by": None,
        "child_count": 0,
        "request_hash": request_fingerprint(body),
        "created_at": now,
        "updated_at": now,
        "started_at": None,
        "finished_at": None,
    }


async def create_job(db: Db, tenant_id: str, body: JobCreate, idempotency_key: str | None) -> CreateResult:
    now = await db_now(db)
    doc = build_job_doc(tenant_id, body, now)
    if idempotency_key is not None:
        doc["idempotency_key"] = idempotency_key
    try:
        await db["jobs"].insert_one(doc)
        return CreateResult(doc=doc, created=True)
    except DuplicateKeyError:
        # Same (tenant, Idempotency-Key) already exists: the unique index decided the race.
        existing = await db["jobs"].find_one({"tenant_id": tenant_id, "idempotency_key": idempotency_key})
        if existing is None:  # pragma: no cover - the winner's insert is already committed
            raise
        if existing.get("request_hash") != doc["request_hash"]:
            raise ApiError(
                409, "idempotency_conflict", "Idempotency-Key was already used with a different request body"
            ) from None
        return CreateResult(doc=existing, created=False)
    except InvalidDocument as exc:
        raise ApiError(422, "validation_error", f"payload cannot be stored: {exc}") from exc


async def get_job(db: Db, tenant_id: str, raw_id: str) -> tuple[dict[str, Any], list[ObjectId]]:
    job_id = parse_job_id(raw_id)
    if job_id is None:
        raise not_found()
    doc = await db["jobs"].find_one({"_id": job_id, "tenant_id": tenant_id})
    if doc is None:
        raise not_found()
    # Children via the multikey index on `parents`; no collection scan.
    children = [
        c["_id"]
        async for c in db["jobs"].find(
            {"parents": job_id, "tenant_id": tenant_id}, {"_id": 1}, limit=MAX_CHILDREN_SHOWN
        )
    ]
    return doc, children


async def list_jobs(
    db: Db,
    tenant_id: str,
    *,
    status: JobStatus | None,
    job_type: str | None,
    cursor: str | None,
    limit: int,
) -> tuple[list[dict[str, Any]], str | None]:
    query: dict[str, Any] = {"tenant_id": tenant_id}
    if status is not None:
        query["status"] = status.value
    if job_type is not None:
        query["type"] = job_type
    if cursor is not None:
        query["_id"] = {"$lt": decode_cursor(cursor)}
    docs = [d async for d in db["jobs"].find(query, sort=[("_id", -1)], limit=limit + 1)]
    next_cursor = encode_cursor(docs[limit - 1]["_id"]) if len(docs) > limit else None
    return docs[:limit], next_cursor


async def cancel_job(db: Db, tenant_id: str, raw_id: str) -> tuple[int, dict[str, Any]]:
    """pending/blocked -> canceled (200); running -> cancel_requested (202); finished -> 409.

    Each branch is one atomic conditional update. If the job changes state between branches
    (e.g. pending -> running), the loop tries again.
    """
    job_id = parse_job_id(raw_id)
    if job_id is None:
        raise not_found()
    jobs = db["jobs"]
    for _ in range(5):
        doc = await jobs.find_one_and_update(
            {"_id": job_id, "tenant_id": tenant_id, "status": {"$in": ["pending", "blocked"]}},
            [{"$set": {"status": "canceled", "finished_at": "$$NOW", "updated_at": "$$NOW"}}],
            return_document=ReturnDocument.AFTER,
        )
        if doc is not None:
            return 200, doc
        doc = await jobs.find_one_and_update(
            {"_id": job_id, "tenant_id": tenant_id, "status": "running"},
            [{"$set": {"cancel_requested": True, "updated_at": "$$NOW"}}],
            return_document=ReturnDocument.AFTER,
        )
        if doc is not None:
            return 202, doc
        doc = await jobs.find_one({"_id": job_id, "tenant_id": tenant_id}, {"status": 1})
        if doc is None:
            raise not_found()
        if doc["status"] in TERMINAL_STATUSES:
            raise ApiError(409, "conflict", f"job is already {doc['status']}")
    raise ApiError(409, "conflict", "job state kept changing; retry the cancel")


async def replay_job(db: Db, tenant_id: str, raw_id: str) -> dict[str, Any]:
    """dead -> pending, attempts reset to 0. Fence and error history are kept. Not dead -> 409."""
    job_id = parse_job_id(raw_id)
    if job_id is None:
        raise not_found()
    doc = await db["jobs"].find_one_and_update(
        {"_id": job_id, "tenant_id": tenant_id, "status": "dead"},
        [
            {
                "$set": {
                    "status": "pending",
                    "attempts": 0,
                    "run_at": "$$NOW",
                    "lease_until": None,
                    "worker_id": None,
                    "cancel_requested": False,
                    "result": None,
                    "finished_at": None,
                    "replay_count": {"$add": [{"$ifNull": ["$replay_count", 0]}, 1]},
                    "replayed_at": "$$NOW",
                    "updated_at": "$$NOW",
                }
            }
        ],
        return_document=ReturnDocument.AFTER,
    )
    if doc is not None:
        return doc
    current = await db["jobs"].find_one({"_id": job_id, "tenant_id": tenant_id}, {"status": 1})
    if current is None:
        raise not_found()
    raise ApiError(409, "conflict", f"only dead jobs can be replayed; job is {current['status']}")


async def job_stats(db: Db, tenant_id: str) -> dict[str, int]:
    counts = {s.value: 0 for s in JobStatus}
    async for row in await db["jobs"].aggregate(
        [{"$match": {"tenant_id": tenant_id}}, {"$group": {"_id": "$status", "n": {"$sum": 1}}}]
    ):
        counts[row["_id"]] = row["n"]
    return counts
