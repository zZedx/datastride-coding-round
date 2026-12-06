"""Cron schedule endpoints."""

from __future__ import annotations

from typing import Any

from bson import ObjectId
from fastapi import APIRouter, Depends, Response
from pymongo import ReturnDocument

from scheduler.auth import Tenant, get_db, get_tenant
from scheduler.core.cron import next_tick
from scheduler.core.jobs import parse_job_id
from scheduler.db import Db, db_now
from scheduler.errors import ApiError, not_found
from scheduler.models import ErrorOut, ScheduleCreate, ScheduleOut, SchedulePatch

router = APIRouter(responses={401: {"model": ErrorOut}, 404: {"model": ErrorOut}})

MAX_SCHEDULES_PER_TENANT = 100


def to_out(doc: dict[str, Any]) -> ScheduleOut:
    return ScheduleOut(
        id=str(doc["_id"]), cron=doc["cron"], job_template=doc["job_template"], enabled=doc["enabled"],
        next_run_at=doc["next_run_at"], last_tick_at=doc.get("last_tick_at"), created_at=doc["created_at"],
    )


@router.post("/schedules", status_code=201, response_model=ScheduleOut, responses={422: {"model": ErrorOut}})
async def create_schedule(body: ScheduleCreate, tenant: Tenant = Depends(get_tenant), db: Db = Depends(get_db)) -> ScheduleOut:
    if await db["schedules"].count_documents({"tenant_id": tenant.id}) >= MAX_SCHEDULES_PER_TENANT:
        raise ApiError(422, "validation_error", f"at most {MAX_SCHEDULES_PER_TENANT} schedules per tenant")
    now = await db_now(db)
    doc = {
        "_id": ObjectId(),
        "tenant_id": tenant.id,
        "cron": body.cron,
        "job_template": body.job_template.model_dump(mode="json"),
        "enabled": body.enabled,
        "next_run_at": next_tick(body.cron, now),
        "last_tick_at": None,
        "created_at": now,
    }
    await db["schedules"].insert_one(doc)
    return to_out(doc)


@router.get("/schedules", response_model=list[ScheduleOut])
async def list_schedules(tenant: Tenant = Depends(get_tenant), db: Db = Depends(get_db)) -> list[ScheduleOut]:
    return [to_out(d) async for d in db["schedules"].find({"tenant_id": tenant.id}, sort=[("_id", -1)])]


@router.patch("/schedules/{schedule_id}", response_model=ScheduleOut)
async def set_enabled(
    schedule_id: str, body: SchedulePatch, tenant: Tenant = Depends(get_tenant), db: Db = Depends(get_db)
) -> ScheduleOut:
    sid = parse_job_id(schedule_id)
    if sid is None:
        raise not_found("schedule")
    current = await db["schedules"].find_one({"_id": sid, "tenant_id": tenant.id}, {"cron": 1})
    if current is None:
        raise not_found("schedule")
    # Re-enabling starts from the next tick after now: ticks while disabled are not "missed".
    doc = await db["schedules"].find_one_and_update(
        {"_id": sid, "tenant_id": tenant.id},
        {"$set": {"enabled": body.enabled, "next_run_at": next_tick(current["cron"], await db_now(db))}},
        return_document=ReturnDocument.AFTER,
    )
    if doc is None:
        raise not_found("schedule")
    return to_out(doc)


@router.delete("/schedules/{schedule_id}", status_code=204)
async def delete_schedule(schedule_id: str, tenant: Tenant = Depends(get_tenant), db: Db = Depends(get_db)) -> Response:
    sid = parse_job_id(schedule_id)
    if sid is None:
        raise not_found("schedule")
    res = await db["schedules"].delete_one({"_id": sid, "tenant_id": tenant.id})
    if res.deleted_count == 0:
        raise not_found("schedule")
    return Response(status_code=204)
