"""Requirement 4.1 / section 8 "Tenant isolation": A cannot read, cancel, list or replay B's jobs."""

from __future__ import annotations

import pytest
from bson import ObjectId
from httpx import AsyncClient

from scheduler.db import Db
from tests.conftest import ALPHA_KEY, BETA_KEY, auth, create_job, force_fields


async def test_other_tenants_job_id_gives_404_like_a_missing_id(api: AsyncClient) -> None:
    job = await create_job(api, ALPHA_KEY)
    as_beta = await api.get(f"/jobs/{job['id']}", headers=auth(BETA_KEY))
    missing = await api.get(f"/jobs/{ObjectId()}", headers=auth(BETA_KEY))
    malformed = await api.get("/jobs/not-an-id", headers=auth(BETA_KEY))
    assert as_beta.status_code == missing.status_code == malformed.status_code == 404
    assert as_beta.json() == missing.json() == malformed.json()


async def test_tenant_cannot_cancel_another_tenants_job(api: AsyncClient) -> None:
    job = await create_job(api, ALPHA_KEY)
    r = await api.post(f"/jobs/{job['id']}/cancel", headers=auth(BETA_KEY))
    assert r.status_code == 404
    still = await api.get(f"/jobs/{job['id']}", headers=auth(ALPHA_KEY))
    assert still.json()["status"] == "pending"


async def test_tenant_cannot_replay_another_tenants_dead_job(api: AsyncClient, db: Db) -> None:
    job = await create_job(api, ALPHA_KEY)
    await force_fields(db, job["id"], status="dead")
    r = await api.post(f"/dlq/{job['id']}/replay", headers=auth(BETA_KEY))
    assert r.status_code == 404
    still = await api.get(f"/jobs/{job['id']}", headers=auth(ALPHA_KEY))
    assert still.json()["status"] == "dead"


async def test_list_dlq_and_stats_only_show_own_jobs(api: AsyncClient, db: Db) -> None:
    a = await create_job(api, ALPHA_KEY)
    a_dead = await create_job(api, ALPHA_KEY)
    await force_fields(db, a_dead["id"], status="dead")
    b = await create_job(api, BETA_KEY)

    a_list = (await api.get("/jobs", headers=auth(ALPHA_KEY))).json()["items"]
    b_list = (await api.get("/jobs", headers=auth(BETA_KEY))).json()["items"]
    assert {j["id"] for j in a_list} == {a["id"], a_dead["id"]}
    assert {j["id"] for j in b_list} == {b["id"]}

    assert (await api.get("/dlq", headers=auth(BETA_KEY))).json()["items"] == []
    b_stats = (await api.get("/stats", headers=auth(BETA_KEY))).json()
    assert b_stats["total"] == 1 and b_stats["counts"]["dead"] == 0


@pytest.mark.parametrize(
    ("method", "path"),
    [
        ("GET", "/jobs"),
        ("POST", "/jobs"),
        ("GET", "/jobs/000000000000000000000000"),
        ("POST", "/jobs/000000000000000000000000/cancel"),
        ("GET", "/dlq"),
        ("POST", "/dlq/000000000000000000000000/replay"),
        ("GET", "/stats"),
    ],
)
async def test_bad_or_missing_key_gets_401_on_every_endpoint(api: AsyncClient, method: str, path: str) -> None:
    body = {"type": "echo"} if method == "POST" and path == "/jobs" else None
    for headers in ({}, auth("wrong-key")):
        r = await api.request(method, path, json=body, headers=headers)
        assert r.status_code == 401, (method, path, r.text)


async def test_stored_job_is_tagged_with_the_creating_tenant(api: AsyncClient, db: Db) -> None:
    job = await create_job(api, BETA_KEY)
    doc = await db["jobs"].find_one({"_id": ObjectId(job["id"])})
    assert doc is not None and doc["tenant_id"] == "tenant-beta"
