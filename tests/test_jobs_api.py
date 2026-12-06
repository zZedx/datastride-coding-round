"""Requirements 4.2 (job fields, validation), 4.3 (API, pagination, stats), 4.6 (cancel), 5.4 (replay)."""

from __future__ import annotations

from datetime import UTC, datetime, timedelta

import pytest
from httpx import AsyncClient

from scheduler.db import Db, db_now
from tests.conftest import ALPHA_KEY, auth, create_job, force_fields


@pytest.mark.parametrize(
    ("body", "field"),
    [
        ({"type": "echo", "priority": 10}, "priority"),
        ({"type": "echo", "priority": -1}, "priority"),
        ({"type": "echo", "priority": "5"}, "priority"),
        ({"type": "echo", "max_attempts": 0}, "max_attempts"),
        ({"type": "echo", "max_attempts": 11}, "max_attempts"),
        ({"type": "nope"}, "type"),
        ({"payload": {}}, "type"),
        ({"type": "echo", "delay_seconds": -1}, "delay_seconds"),
        ({"type": "echo", "unknown_field": 1}, "unknown_field"),
        ({"type": "echo", "payload": {"blob": "x" * (64 * 1024)}}, "payload"),
    ],
)
async def test_bad_input_gets_422_with_a_clear_message(api: AsyncClient, body: dict[str, object], field: str) -> None:
    r = await api.post("/jobs", json=body, headers=auth(ALPHA_KEY))
    assert r.status_code == 422, r.text
    err = r.json()["error"]
    assert err["code"] == "validation_error"
    assert field in err["message"]


async def test_run_at_and_delay_seconds_together_is_422(api: AsyncClient) -> None:
    body = {"type": "echo", "delay_seconds": 5, "run_at": "2030-01-01T00:00:00Z"}
    r = await api.post("/jobs", json=body, headers=auth(ALPHA_KEY))
    assert r.status_code == 422
    assert "not both" in r.json()["error"]["message"]


async def test_payload_just_under_64kb_is_accepted(api: AsyncClient) -> None:
    blob = "x" * (64 * 1024 - len('{"b":""}'))
    r = await api.post("/jobs", json={"type": "echo", "payload": {"b": blob}}, headers=auth(ALPHA_KEY))
    assert r.status_code == 201


async def test_new_job_has_all_required_fields_and_defaults(api: AsyncClient) -> None:
    job = await create_job(api, ALPHA_KEY, payload={"hello": "world"})
    assert job["status"] == "pending"
    assert job["priority"] == 5
    assert job["max_attempts"] == 3
    assert job["timeout_seconds"] == 300
    assert job["attempts"] == 0
    assert job["fence"] == 0
    assert job["payload"] == {"hello": "world"}
    assert job["result"] is None and job["error"] is None
    for field in ("created_at", "updated_at", "run_at"):
        assert datetime.fromisoformat(job[field]).tzinfo is not None, f"{field} has no timezone"


async def test_delay_seconds_sets_run_at_from_database_time(api: AsyncClient, db: Db) -> None:
    before = await db_now(db)
    job = await create_job(api, ALPHA_KEY, delay_seconds=120)
    run_at = datetime.fromisoformat(job["run_at"])
    assert before + timedelta(seconds=119) <= run_at <= before + timedelta(seconds=125)


async def test_naive_run_at_is_read_as_utc(api: AsyncClient) -> None:
    job = await create_job(api, ALPHA_KEY, run_at="2030-01-01T10:00:00")
    assert datetime.fromisoformat(job["run_at"]) == datetime(2030, 1, 1, 10, tzinfo=UTC)


async def test_get_job_shows_parents_and_children(api: AsyncClient) -> None:
    job = await create_job(api, ALPHA_KEY)
    r = await api.get(f"/jobs/{job['id']}", headers=auth(ALPHA_KEY))
    assert r.status_code == 200
    assert r.json()["parents"] == [] and r.json()["children"] == []


async def test_cursor_pagination_walks_every_job_once(api: AsyncClient) -> None:
    created = {(await create_job(api, ALPHA_KEY))["id"] for _ in range(25)}
    seen: list[str] = []
    cursor: str | None = None
    pages = 0
    while True:
        params: dict[str, str | int] = {"limit": 10}
        if cursor:
            params["cursor"] = cursor
        page = (await api.get("/jobs", params=params, headers=auth(ALPHA_KEY))).json()
        seen += [j["id"] for j in page["items"]]
        pages += 1
        cursor = page["next_cursor"]
        if cursor is None:
            break
    assert pages == 3
    assert len(seen) == len(set(seen)) == 25
    assert set(seen) == created


async def test_list_filters_by_status_and_type(api: AsyncClient, db: Db) -> None:
    echo = await create_job(api, ALPHA_KEY, type="echo")
    sleep = await create_job(api, ALPHA_KEY, type="sleep", payload={"seconds": 1})
    await force_fields(db, sleep["id"], status="succeeded")
    by_type = (await api.get("/jobs", params={"type": "sleep"}, headers=auth(ALPHA_KEY))).json()["items"]
    by_status = (await api.get("/jobs", params={"status": "pending"}, headers=auth(ALPHA_KEY))).json()["items"]
    assert [j["id"] for j in by_type] == [sleep["id"]]
    assert [j["id"] for j in by_status] == [echo["id"]]


async def test_bad_cursor_and_bad_status_filter_are_422(api: AsyncClient) -> None:
    assert (await api.get("/jobs", params={"cursor": "!!!"}, headers=auth(ALPHA_KEY))).status_code == 422
    assert (await api.get("/jobs", params={"status": "nope"}, headers=auth(ALPHA_KEY))).status_code == 422


async def test_cancel_pending_job_is_immediate(api: AsyncClient) -> None:
    job = await create_job(api, ALPHA_KEY, delay_seconds=60)
    r = await api.post(f"/jobs/{job['id']}/cancel", headers=auth(ALPHA_KEY))
    assert r.status_code == 200
    assert r.json()["status"] == "canceled"


async def test_cancel_blocked_job_is_immediate(api: AsyncClient, db: Db) -> None:
    job = await create_job(api, ALPHA_KEY)
    await force_fields(db, job["id"], status="blocked")
    r = await api.post(f"/jobs/{job['id']}/cancel", headers=auth(ALPHA_KEY))
    assert r.status_code == 200 and r.json()["status"] == "canceled"


async def test_cancel_running_job_marks_cancel_requested(api: AsyncClient, db: Db) -> None:
    job = await create_job(api, ALPHA_KEY)
    await force_fields(db, job["id"], status="running", fence=1)
    r = await api.post(f"/jobs/{job['id']}/cancel", headers=auth(ALPHA_KEY))
    assert r.status_code == 202
    assert r.json()["status"] == "running" and r.json()["cancel_requested"] is True


@pytest.mark.parametrize("final", ["succeeded", "dead", "canceled"])
async def test_cancel_finished_job_is_409(api: AsyncClient, db: Db, final: str) -> None:
    job = await create_job(api, ALPHA_KEY)
    await force_fields(db, job["id"], status=final)
    r = await api.post(f"/jobs/{job['id']}/cancel", headers=auth(ALPHA_KEY))
    assert r.status_code == 409
    assert r.json()["error"]["code"] == "conflict"


async def test_stats_counts_jobs_by_status(api: AsyncClient, db: Db) -> None:
    for _ in range(3):
        await create_job(api, ALPHA_KEY)
    done = await create_job(api, ALPHA_KEY)
    await force_fields(db, done["id"], status="succeeded")
    stats = (await api.get("/stats", headers=auth(ALPHA_KEY))).json()
    assert stats["counts"]["pending"] == 3
    assert stats["counts"]["succeeded"] == 1
    assert stats["counts"]["running"] == 0
    assert stats["total"] == 4


async def test_dlq_lists_dead_jobs_and_replay_resets_attempts_keeps_fence_and_history(
    api: AsyncClient, db: Db
) -> None:
    job = await create_job(api, ALPHA_KEY, type="fail")
    history = [{"at": datetime.now(UTC), "attempt": 3, "worker_id": "w1", "fence": 3, "message": "boom"}]
    await force_fields(db, job["id"], status="dead", attempts=3, fence=3, errors=history)

    dlq = (await api.get("/dlq", headers=auth(ALPHA_KEY))).json()["items"]
    assert [j["id"] for j in dlq] == [job["id"]]
    assert dlq[0]["errors"][0]["message"] == "boom"

    r = await api.post(f"/dlq/{job['id']}/replay", headers=auth(ALPHA_KEY))
    assert r.status_code == 200
    replayed = r.json()
    assert replayed["status"] == "pending"
    assert replayed["attempts"] == 0
    assert replayed["fence"] == 3
    assert replayed["errors"][0]["message"] == "boom"

    again = await api.post(f"/dlq/{job['id']}/replay", headers=auth(ALPHA_KEY))
    assert again.status_code == 409
    assert await db["jobs"].count_documents({}) == 1


async def test_replay_of_a_job_that_is_not_dead_is_409(api: AsyncClient) -> None:
    job = await create_job(api, ALPHA_KEY)
    r = await api.post(f"/dlq/{job['id']}/replay", headers=auth(ALPHA_KEY))
    assert r.status_code == 409


async def test_oversized_request_body_is_413(api: AsyncClient) -> None:
    big = "x" * (5 * 1024 * 1024)
    r = await api.post("/jobs", content=big, headers={**auth(ALPHA_KEY), "Content-Type": "application/json"})
    assert r.status_code == 413
    assert r.json()["error"]["code"] == "payload_too_large"


async def test_listing_by_type_uses_the_tenant_type_index(api: AsyncClient, db: Db) -> None:
    """Kartik's review: GET /jobs?type=... must not scan the tenant's whole job list."""
    await create_job(api, ALPHA_KEY)
    plan = await db["jobs"].find({"tenant_id": "tenant-alpha", "type": "echo"}).sort("_id", -1).limit(51).explain()
    assert "list_by_type" in str(plan["queryPlanner"]["winningPlan"])
