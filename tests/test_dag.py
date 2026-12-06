"""5.5 DAG: loops rejected with the path, all-or-nothing workflows, unblock exactly once, cascade
cancel / hold / continue (from worker failure, reaper and API cancel), child created while its parent
is finishing."""

from __future__ import annotations

import asyncio
import re
from typing import Any

import pytest
from bson import ObjectId
from httpx import AsyncClient

from scheduler.config import Settings
from scheduler.core import finish
from scheduler.core.dag import find_cycle
from scheduler.core.leases import claim_for_tenant, claim_next
from scheduler.core.reaper import reap_expired
from scheduler.db import Db, db_now
from tests.conftest import ALPHA_KEY, BETA_KEY, auth, create_job, fast, get_doc, running_worker, wait_until


async def workflow(api: AsyncClient, jobs: list[dict[str, Any]], key: str = ALPHA_KEY) -> dict[str, Any]:
    r = await api.post("/workflows", json={"jobs": jobs}, headers=auth(key))
    assert r.status_code == 201, r.text
    out: dict[str, Any] = r.json()["jobs"]
    return out


def j(key: str, *deps: str, **extra: Any) -> dict[str, Any]:
    return {"key": key, "type": extra.pop("type", "echo"), "depends_on": list(deps), **extra}


async def claim_job(db: Db, job_id: str, settings: Settings) -> dict[str, Any]:
    """Claim one specific job (it must be the tenant's only ready one)."""
    job = await claim_for_tenant(db, "tenant-alpha", "w", await db_now(db), settings)
    assert job is not None and str(job["_id"]) == job_id, job
    return job


# ---------------------------------------------------------------- loops and validation

def test_find_cycle_reports_the_loop_path() -> None:
    assert find_cycle({"a": ["b"], "b": ["c"], "c": ["a"]}) == ["a", "b", "c", "a"]
    assert find_cycle({"a": ["a"]}) == ["a", "a"]
    assert find_cycle({"a": [], "b": ["a"], "c": ["a", "b"]}) is None


async def test_workflow_with_a_loop_is_422_with_the_path_and_creates_nothing(api: AsyncClient, db: Db) -> None:
    r = await api.post("/workflows", json={"jobs": [j("a", "b"), j("b", "c"), j("c", "a"), j("d")]},
                       headers=auth(ALPHA_KEY))
    assert r.status_code == 422
    msg = r.json()["error"]["message"]
    assert re.search(r"(\w) -> \w -> \w -> \1", msg), msg
    assert set(r.json()["error"]["details"]["cycle"]) == {"a", "b", "c"}
    assert await db["jobs"].count_documents({}) == 0


async def test_self_dependency_is_422_with_the_path(api: AsyncClient) -> None:
    r = await api.post("/workflows", json={"jobs": [j("a", "a")]}, headers=auth(ALPHA_KEY))
    assert r.status_code == 422
    assert "a -> a" in r.json()["error"]["message"]


async def test_unknown_key_or_other_tenants_job_is_rejected_and_nothing_is_created(api: AsyncClient, db: Db) -> None:
    other = await create_job(api, BETA_KEY)
    bad_key = await api.post("/workflows", json={"jobs": [j("a"), j("b", "nope")]}, headers=auth(ALPHA_KEY))
    foreign = await api.post("/workflows", json={"jobs": [j("a"), j("b", "a", other["id"])]}, headers=auth(ALPHA_KEY))
    assert bad_key.status_code == 422 and foreign.status_code == 422
    assert await db["jobs"].count_documents({"tenant_id": "tenant-alpha"}) == 0
    direct = await api.post("/jobs", json={"type": "echo", "depends_on": [other["id"]]}, headers=auth(ALPHA_KEY))
    assert direct.status_code == 422


async def test_workflow_limit_is_500_jobs(api: AsyncClient) -> None:
    r = await api.post("/workflows", json={"jobs": [j(f"k{i}") for i in range(501)]}, headers=auth(ALPHA_KEY))
    assert r.status_code == 422


async def test_workflow_creates_blocked_children_and_runs_in_order(api: AsyncClient, db: Db, settings: Settings) -> None:
    jobs = await workflow(api, [j("extract"), j("transform", "extract"), j("load", "transform"),
                                j("report", "extract", "load")])
    assert jobs["extract"]["status"] == "pending"
    assert {jobs[k]["status"] for k in ("transform", "load", "report")} == {"blocked"}
    async with running_worker(db, fast(settings), "w-dag"):
        await wait_until(lambda: _all_status(db, "succeeded", 4), timeout=15)
    docs = {k: await get_doc(db, ObjectId(v["id"])) for k, v in jobs.items()}
    assert docs["extract"]["finished_at"] <= docs["transform"]["started_at"]
    assert docs["load"]["finished_at"] <= docs["report"]["started_at"]


async def _all_status(db: Db, status: str, n: int) -> bool:
    return await db["jobs"].count_documents({"status": status}) == n


# ---------------------------------------------------------------- unblock exactly once

@pytest.mark.parametrize("round_no", range(20))
async def test_parents_finishing_together_unblock_the_child_exactly_once(
    api: AsyncClient, db: Db, settings: Settings, round_no: int
) -> None:
    s = fast(settings, lease_seconds=30)
    jobs = await workflow(api, [j("p1"), j("p2"), j("p3"), j("child", "p1", "p2", "p3")])
    claimed = [await claim_next(db, f"w{i}", s) for i in range(3)]
    assert all(c is not None for c in claimed)
    # Three workers finish the three parents at the same moment.
    await asyncio.gather(*(finish.finish_success(db, c["_id"], c["fence"], "ok") for c in claimed if c))
    child = await get_doc(db, ObjectId(jobs["child"]["id"]))
    assert child["status"] == "pending"
    assert child["waiting_on"] == []
    assert child["unblock_count"] == 1


async def test_child_is_not_unblocked_early_by_one_of_two_parents(api: AsyncClient, db: Db, settings: Settings) -> None:
    s = fast(settings, lease_seconds=30)
    jobs = await workflow(api, [j("p1"), j("p2", delay_seconds=3600), j("child", "p1", "p2")])
    p1 = await claim_job(db, jobs["p1"]["id"], s)
    await finish.finish_success(db, p1["_id"], p1["fence"], "ok")
    child = await get_doc(db, ObjectId(jobs["child"]["id"]))
    assert child["status"] == "blocked" and child["waiting_on"] == [ObjectId(jobs["p2"]["id"])]


async def test_unblocked_child_still_respects_its_own_run_at(api: AsyncClient, db: Db, settings: Settings) -> None:
    s = fast(settings, lease_seconds=30)
    jobs = await workflow(api, [j("p"), j("child", "p", delay_seconds=3600)])
    p = await claim_job(db, jobs["p"]["id"], s)
    await finish.finish_success(db, p["_id"], p["fence"], "ok")
    assert (await get_doc(db, ObjectId(jobs["child"]["id"])))["status"] == "pending"
    assert await claim_next(db, "w", s) is None  # pending, but its run_at is an hour away


@pytest.mark.parametrize("round_no", range(20))
async def test_child_created_while_its_parent_is_finishing_is_never_left_blocked(
    api: AsyncClient, db: Db, settings: Settings, round_no: int
) -> None:
    """Kartik's case: POST /jobs with depends_on races the parent's success write."""
    s = fast(settings, lease_seconds=30)
    parent = await create_job(api, ALPHA_KEY)
    claimed = await claim_job(db, parent["id"], s)
    _, resp = await asyncio.gather(
        finish.finish_success(db, claimed["_id"], claimed["fence"], "ok"),
        api.post("/jobs", json={"type": "echo", "depends_on": [parent["id"]]}, headers=auth(ALPHA_KEY)),
    )
    assert resp.status_code == 201, resp.text
    child = await get_doc(db, ObjectId(resp.json()["id"]))
    assert (await get_doc(db, claimed["_id"]))["status"] == "succeeded"
    assert child["status"] == "pending" and child["waiting_on"] == [], child


# ---------------------------------------------------------------- parent failure: cancel / hold / continue

async def _kill(db: Db, job_id: str, settings: Settings) -> None:
    job = await claim_job(db, job_id, settings)
    await finish.finish_failure(db, job["_id"], job["fence"], "boom", settings, permanent=True)


async def test_cascade_cancel_reaches_all_descendants_and_a_two_parent_job_once(
    api: AsyncClient, db: Db, settings: Settings
) -> None:
    #   a -> b -> d -> e        (b, c, d, e use the default policy: cancel)
    #   a -> c -> d
    s = fast(settings, lease_seconds=30)
    jobs = await workflow(api, [j("a"), j("b", "a"), j("c", "a"), j("d", "b", "c"), j("e", "d")])
    await _kill(db, jobs["a"]["id"], s)
    docs = {k: await get_doc(db, ObjectId(v["id"])) for k, v in jobs.items()}
    assert docs["a"]["status"] == "dead"
    assert {docs[k]["status"] for k in "bcde"} == {"canceled"}
    assert docs["b"]["canceled_by"] == docs["a"]["_id"] and docs["c"]["canceled_by"] == docs["a"]["_id"]
    assert docs["d"]["canceled_by"] in (docs["b"]["_id"], docs["c"]["_id"])
    assert docs["e"]["canceled_by"] == docs["d"]["_id"]
    assert all(docs[k]["cancel_root"] == docs["a"]["_id"] for k in "bcde")
    out = (await api.get(f"/jobs/{jobs['d']['id']}", headers=auth(ALPHA_KEY))).json()
    assert out["canceled_by"] in (jobs["b"]["id"], jobs["c"]["id"])


async def test_hold_child_waits_and_continues_after_parent_replay_succeeds(
    api: AsyncClient, db: Db, settings: Settings
) -> None:
    s = fast(settings, lease_seconds=30)
    jobs = await workflow(api, [j("a"), j("b", "a", on_parent_failure="hold")])
    await _kill(db, jobs["a"]["id"], s)
    assert (await get_doc(db, ObjectId(jobs["b"]["id"])))["status"] == "blocked"
    r = await api.post(f"/dlq/{jobs['a']['id']}/replay", headers=auth(ALPHA_KEY))
    assert r.status_code == 200
    a = await claim_job(db, jobs["a"]["id"], s)
    await finish.finish_success(db, a["_id"], a["fence"], "ok")
    assert (await get_doc(db, ObjectId(jobs["b"]["id"])))["status"] == "pending"


async def test_continue_child_runs_as_if_the_parent_succeeded(api: AsyncClient, db: Db, settings: Settings) -> None:
    s = fast(settings, lease_seconds=30)
    jobs = await workflow(api, [j("a"), j("b", "a", on_parent_failure="continue")])
    await _kill(db, jobs["a"]["id"], s)
    b = await get_doc(db, ObjectId(jobs["b"]["id"]))
    assert b["status"] == "pending" and b["waiting_on"] == []


async def test_reaper_marking_parent_dead_cascades_to_children(api: AsyncClient, db: Db, settings: Settings) -> None:
    """Kartik: cascade must also run when the reaper (not a worker) ends the parent."""
    s = fast(settings, lease_seconds=0.2)
    jobs = await workflow(api, [j("a", max_attempts=1), j("b", "a"), j("c", "a", on_parent_failure="continue")])
    await claim_job(db, jobs["a"]["id"], s)  # the worker then dies: no heartbeat, no outcome

    async def reaped() -> list[dict[str, Any]]:
        return await reap_expired(db, await db_now(db), s)

    await wait_until(reaped, timeout=5)
    assert (await get_doc(db, ObjectId(jobs["a"]["id"])))["status"] == "dead"
    b = await get_doc(db, ObjectId(jobs["b"]["id"]))
    c = await get_doc(db, ObjectId(jobs["c"]["id"]))
    assert b["status"] == "canceled" and b["canceled_by"] == ObjectId(jobs["a"]["id"])
    assert c["status"] == "pending"


async def test_api_cancel_of_a_parent_cascades_to_children(api: AsyncClient, db: Db) -> None:
    jobs = await workflow(api, [j("a", delay_seconds=3600), j("b", "a"), j("c", "b"), j("h", "a", on_parent_failure="hold")])
    r = await api.post(f"/jobs/{jobs['a']['id']}/cancel", headers=auth(ALPHA_KEY))
    assert r.status_code == 200
    statuses = {k: (await get_doc(db, ObjectId(v["id"])))["status"] for k, v in jobs.items()}
    assert statuses == {"a": "canceled", "b": "canceled", "c": "canceled", "h": "blocked"}


async def test_child_of_an_already_dead_parent_follows_its_policy_at_creation(api: AsyncClient, db: Db, settings: Settings) -> None:
    s = fast(settings, lease_seconds=30)
    parent = await create_job(api, ALPHA_KEY)
    await _kill(db, parent["id"], s)
    cancel = await create_job(api, ALPHA_KEY, depends_on=[parent["id"]])
    hold = await create_job(api, ALPHA_KEY, depends_on=[parent["id"]], on_parent_failure="hold")
    cont = await create_job(api, ALPHA_KEY, depends_on=[parent["id"]], on_parent_failure="continue")
    assert (cancel["status"], cancel["canceled_by"]) == ("canceled", parent["id"])
    assert hold["status"] == "blocked" and cont["status"] == "pending"
