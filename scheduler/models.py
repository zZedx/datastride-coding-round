"""Pydantic request/response bodies."""

from __future__ import annotations

import json
from datetime import UTC, datetime
from enum import StrEnum
from typing import Any, Literal

from pydantic import BaseModel, ConfigDict, Field, StrictInt, field_validator, model_validator

MAX_PAYLOAD_BYTES = 64 * 1024

# Built-in handlers (scheduler/worker/handlers.py must provide exactly these).
JobType = Literal["echo", "sleep", "fail", "flaky"]


class JobStatus(StrEnum):
    blocked = "blocked"
    pending = "pending"
    running = "running"
    succeeded = "succeeded"
    dead = "dead"
    canceled = "canceled"


TERMINAL_STATUSES = frozenset({JobStatus.succeeded, JobStatus.dead, JobStatus.canceled})


class OnParentFailure(StrEnum):
    cancel = "cancel"
    hold = "hold"
    continue_ = "continue"


class ErrorDetail(BaseModel):
    code: str
    message: str
    details: Any = None


class ErrorOut(BaseModel):
    error: ErrorDetail


class HealthOut(BaseModel):
    status: str
    database: str


class MeOut(BaseModel):
    tenant_id: str
    name: str
    weight: int


def payload_size(payload: Any) -> int:
    return len(json.dumps(payload, separators=(",", ":"), ensure_ascii=False).encode("utf-8"))


class JobCreate(BaseModel):
    model_config = ConfigDict(extra="forbid")

    type: JobType
    payload: Any = Field(default_factory=dict, description="Any JSON value, at most 64 KB encoded.")
    priority: StrictInt = Field(default=5, ge=0, le=9, description="0 lowest, 9 highest.")
    run_at: datetime | None = Field(default=None, description="UTC time; naive values are read as UTC.")
    delay_seconds: float | None = Field(default=None, ge=0, le=365 * 24 * 3600)
    max_attempts: StrictInt = Field(default=3, ge=1, le=10)
    timeout_seconds: StrictInt = Field(default=300, ge=1, le=24 * 3600)
    depends_on: list[str] = Field(default_factory=list, max_length=100,
                                  description="Parent job ids (POST /jobs) or local keys / job ids (workflows).")
    on_parent_failure: OnParentFailure = OnParentFailure.cancel

    @field_validator("payload")
    @classmethod
    def _payload_size(cls, v: Any) -> Any:
        size = payload_size(v)
        if size > MAX_PAYLOAD_BYTES:
            raise ValueError(f"payload is {size} bytes; the limit is {MAX_PAYLOAD_BYTES} bytes")
        return v

    @field_validator("run_at")
    @classmethod
    def _utc(cls, v: datetime | None) -> datetime | None:
        if v is None:
            return None
        return v.replace(tzinfo=UTC) if v.tzinfo is None else v.astimezone(UTC)

    @model_validator(mode="after")
    def _one_run_time(self) -> JobCreate:
        if self.run_at is not None and self.delay_seconds is not None:
            raise ValueError("set run_at or delay_seconds, not both")
        return self


class WorkflowJobIn(JobCreate):
    key: str = Field(min_length=1, max_length=64)


MAX_WORKFLOW_JOBS = 500


class WorkflowCreate(BaseModel):
    model_config = ConfigDict(extra="forbid")

    jobs: list[WorkflowJobIn] = Field(min_length=1, max_length=MAX_WORKFLOW_JOBS)


class JobError(BaseModel):
    at: datetime
    attempt: int
    worker_id: str | None = None
    fence: int | None = None
    message: str


class JobOut(BaseModel):
    id: str
    tenant_id: str
    type: str
    payload: Any
    priority: int
    status: JobStatus
    run_at: datetime
    attempts: int
    max_attempts: int
    timeout_seconds: int
    fence: int
    worker_id: str | None = None
    lease_until: datetime | None = None
    cancel_requested: bool = False
    result: Any = None
    error: str | None = None
    errors: list[JobError] = Field(default_factory=list)
    parents: list[str] = Field(default_factory=list)
    children: list[str] | None = Field(default=None, description="Only filled on GET /jobs/{id}.")
    waiting_on: list[str] = Field(default_factory=list)
    on_parent_failure: OnParentFailure = OnParentFailure.cancel
    canceled_by: str | None = None
    created_at: datetime
    updated_at: datetime
    started_at: datetime | None = None
    finished_at: datetime | None = None


class JobPage(BaseModel):
    items: list[JobOut]
    next_cursor: str | None = None


class WorkflowOut(BaseModel):
    workflow_id: str
    jobs: dict[str, JobOut]


class StatsOut(BaseModel):
    tenant_id: str
    counts: dict[JobStatus, int]
    total: int


class JobTemplate(BaseModel):
    model_config = ConfigDict(extra="forbid")

    type: JobType
    payload: Any = Field(default_factory=dict)
    priority: StrictInt = Field(default=5, ge=0, le=9)
    max_attempts: StrictInt = Field(default=3, ge=1, le=10)
    timeout_seconds: StrictInt = Field(default=300, ge=1, le=24 * 3600)

    @field_validator("payload")
    @classmethod
    def _payload_size(cls, v: Any) -> Any:
        if payload_size(v) > MAX_PAYLOAD_BYTES:
            raise ValueError(f"payload is over {MAX_PAYLOAD_BYTES} bytes")
        return v


class ScheduleCreate(BaseModel):
    model_config = ConfigDict(extra="forbid")

    cron: str = Field(description="5-field cron expression, evaluated in UTC.")
    job_template: JobTemplate
    enabled: bool = True

    @field_validator("cron")
    @classmethod
    def _cron(cls, v: str) -> str:
        from scheduler.core.cron import valid_cron

        v = " ".join(v.split())
        if not valid_cron(v):
            raise ValueError("must be a valid 5-field cron expression (minute hour day month weekday)")
        return v


class SchedulePatch(BaseModel):
    model_config = ConfigDict(extra="forbid")

    enabled: bool


class ScheduleOut(BaseModel):
    id: str
    cron: str
    job_template: dict[str, Any]
    enabled: bool
    next_run_at: datetime
    last_tick_at: datetime | None = None
    created_at: datetime


class MetricsOut(BaseModel):
    tenant_id: str
    as_of: datetime
    queue_depth: int
    delayed: int
    blocked: int
    running: int
    succeeded: int
    dead: int
    canceled: int
    claims_last_minute: int
    retry_count: int
    lease_expiries: int
    avg_wait_seconds: float | None
