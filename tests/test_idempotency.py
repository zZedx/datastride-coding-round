"""Section 8 "Idempotency": the same Idempotency-Key sent 20 times at once creates exactly one job."""

from __future__ import annotations

import asyncio

import pytest
from httpx import AsyncClient

from scheduler.db import Db
from tests.conftest import ALPHA_KEY, BETA_KEY, auth

ROUNDS = 20


@pytest.mark.parametrize("round_no", range(ROUNDS))
async def test_same_key_sent_20_times_at_once_creates_exactly_one_job(
    api: AsyncClient, db: Db, round_no: int
) -> None:
    key = f"idem-{round_no}"
    body = {"type": "echo", "payload": {"n": round_no}}
    responses = await asyncio.gather(
        *[api.post("/jobs", json=body, headers={**auth(ALPHA_KEY), "Idempotency-Key": key}) for _ in range(20)]
    )
    codes = sorted(r.status_code for r in responses)
    assert codes == [200] * 19 + [201]
    assert len({r.json()["id"] for r in responses}) == 1
    assert await db["jobs"].count_documents({"tenant_id": "tenant-alpha", "idempotency_key": key}) == 1


async def test_same_key_with_a_different_body_is_409(api: AsyncClient) -> None:
    headers = {**auth(ALPHA_KEY), "Idempotency-Key": "k1"}
    first = await api.post("/jobs", json={"type": "echo", "payload": {"a": 1}}, headers=headers)
    second = await api.post("/jobs", json={"type": "echo", "payload": {"a": 2}}, headers=headers)
    assert first.status_code == 201
    assert second.status_code == 409
    assert second.json()["error"]["code"] == "idempotency_conflict"


async def test_same_key_in_two_tenants_creates_two_jobs(api: AsyncClient) -> None:
    body = {"type": "echo"}
    a = await api.post("/jobs", json=body, headers={**auth(ALPHA_KEY), "Idempotency-Key": "shared"})
    b = await api.post("/jobs", json=body, headers={**auth(BETA_KEY), "Idempotency-Key": "shared"})
    assert a.status_code == b.status_code == 201
    assert a.json()["id"] != b.json()["id"]


async def test_retry_after_timeout_returns_the_original_job(api: AsyncClient) -> None:
    headers = {**auth(ALPHA_KEY), "Idempotency-Key": "retry-me"}
    first = await api.post("/jobs", json={"type": "echo"}, headers=headers)
    again = await api.post("/jobs", json={"type": "echo"}, headers=headers)
    assert again.status_code == 200
    assert again.headers["Idempotent-Replayed"] == "true"
    assert again.json()["id"] == first.json()["id"]
