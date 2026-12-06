"""Pydantic request/response bodies."""

from __future__ import annotations

from typing import Any

from pydantic import BaseModel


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
