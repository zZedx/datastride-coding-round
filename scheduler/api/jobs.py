"""Job, DLQ and stats endpoints."""

from __future__ import annotations

from fastapi import APIRouter, Depends, Header, Query, Response

from scheduler.auth import Tenant, get_db, get_tenant
from scheduler.core import jobs as core
from scheduler.db import Db
from scheduler.errors import ApiError
from scheduler.core.metrics import tenant_metrics
from scheduler.models import (ErrorOut, JobCreate, JobOut, JobPage, JobStatus, MetricsOut, StatsOut, WorkflowCreate,
                              WorkflowOut)

router = APIRouter(responses={401: {"model": ErrorOut}, 404: {"model": ErrorOut}})


@router.post("/jobs", status_code=201, response_model=JobOut, responses={409: {"model": ErrorOut}})
async def create_job(
    body: JobCreate,
    response: Response,
    tenant: Tenant = Depends(get_tenant),
    db: Db = Depends(get_db),
    idempotency_key: str | None = Header(default=None, alias="Idempotency-Key"),
) -> JobOut:
    if idempotency_key is not None and not (1 <= len(idempotency_key) <= 255):
        raise ApiError(422, "validation_error", "Idempotency-Key must be 1-255 characters")
    result = await core.create_job(db, tenant.id, body, idempotency_key)
    if not result.created:
        response.status_code = 200
        response.headers["Idempotent-Replayed"] = "true"
    return core.to_job_out(result.doc)


@router.get("/jobs/{job_id}", response_model=JobOut)
async def get_job(job_id: str, tenant: Tenant = Depends(get_tenant), db: Db = Depends(get_db)) -> JobOut:
    doc, children = await core.get_job(db, tenant.id, job_id)
    return core.to_job_out(doc, children)


@router.get("/jobs", response_model=JobPage)
async def list_jobs(
    status: JobStatus | None = None,
    type: str | None = Query(default=None, max_length=64),
    cursor: str | None = Query(default=None, max_length=64),
    limit: int = Query(default=50, ge=1, le=200),
    tenant: Tenant = Depends(get_tenant),
    db: Db = Depends(get_db),
) -> JobPage:
    docs, next_cursor = await core.list_jobs(
        db, tenant.id, status=status, job_type=type, cursor=cursor, limit=limit
    )
    return JobPage(items=[core.to_job_out(d) for d in docs], next_cursor=next_cursor)


@router.post(
    "/jobs/{job_id}/cancel",
    response_model=JobOut,
    responses={202: {"model": JobOut, "description": "Running job: cancel requested"}, 409: {"model": ErrorOut}},
)
async def cancel_job(
    job_id: str, response: Response, tenant: Tenant = Depends(get_tenant), db: Db = Depends(get_db)
) -> JobOut:
    status_code, doc = await core.cancel_job(db, tenant.id, job_id)
    response.status_code = status_code
    return core.to_job_out(doc)


@router.get("/dlq", response_model=JobPage)
async def list_dlq(
    cursor: str | None = Query(default=None, max_length=64),
    limit: int = Query(default=50, ge=1, le=200),
    tenant: Tenant = Depends(get_tenant),
    db: Db = Depends(get_db),
) -> JobPage:
    docs, next_cursor = await core.list_jobs(
        db, tenant.id, status=JobStatus.dead, job_type=None, cursor=cursor, limit=limit
    )
    return JobPage(items=[core.to_job_out(d) for d in docs], next_cursor=next_cursor)


@router.post("/dlq/{job_id}/replay", response_model=JobOut, responses={409: {"model": ErrorOut}})
async def replay_dead_job(job_id: str, tenant: Tenant = Depends(get_tenant), db: Db = Depends(get_db)) -> JobOut:
    return core.to_job_out(await core.replay_job(db, tenant.id, job_id))


@router.get("/stats", response_model=StatsOut)
async def stats(tenant: Tenant = Depends(get_tenant), db: Db = Depends(get_db)) -> StatsOut:
    counts = await core.job_stats(db, tenant.id)
    return StatsOut(tenant_id=tenant.id, counts=counts, total=sum(counts.values()))


@router.post("/workflows", status_code=201, response_model=WorkflowOut, responses={422: {"model": ErrorOut}})
async def create_workflow(
    body: WorkflowCreate, tenant: Tenant = Depends(get_tenant), db: Db = Depends(get_db)
) -> WorkflowOut:
    workflow_id, docs = await core.create_workflow(db, tenant.id, body)
    return WorkflowOut(workflow_id=str(workflow_id), jobs={k: core.to_job_out(d) for k, d in docs.items()})


@router.get("/metrics", response_model=MetricsOut)
async def metrics(tenant: Tenant = Depends(get_tenant), db: Db = Depends(get_db)) -> MetricsOut:
    """Queue depth, running, claim rate, retries, lease expiries and wait time for the caller's tenant."""
    return MetricsOut(**await tenant_metrics(db, tenant.id))
