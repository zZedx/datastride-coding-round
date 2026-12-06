"""Tenant auth: X-API-Key header -> tenant. Keys are stored as SHA-256 hashes."""

from __future__ import annotations

import hashlib

from fastapi import Depends, Header, Request
from pydantic import BaseModel

from scheduler.db import Db
from scheduler.errors import ApiError


class Tenant(BaseModel):
    id: str
    name: str
    weight: int


def hash_api_key(key: str) -> str:
    # Keys are high-entropy random tokens, so a fast hash is enough and lets us look the key up by index.
    return hashlib.sha256(key.encode("utf-8")).hexdigest()


def get_db(request: Request) -> Db:
    db: Db = request.app.state.db
    return db


async def get_tenant(
    db: Db = Depends(get_db),
    x_api_key: str | None = Header(default=None, alias="X-API-Key"),
) -> Tenant:
    if not x_api_key:
        raise ApiError(401, "unauthorized", "missing X-API-Key header")
    doc = await db["tenants"].find_one({"api_key_hash": hash_api_key(x_api_key)})
    if doc is None:
        raise ApiError(401, "unauthorized", "invalid API key")
    return Tenant(id=doc["_id"], name=doc["name"], weight=doc["weight"])
