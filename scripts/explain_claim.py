"""Print MongoDB explain("executionStats") for the claim, reaper and children queries on a big collection.

Run inside the compose network (uses its own database, scheduler_explain):
    docker compose run --rm tests python -m scripts.explain_claim
"""

from __future__ import annotations

import asyncio
import json
import os
import random
from datetime import timedelta
from typing import Any

from bson import ObjectId

from scheduler.config import Settings
from scheduler.core.jobs import build_job_doc
from scheduler.db import db_now, ensure_indexes, make_client
from scheduler.models import JobCreate

N_JOBS = int(os.environ.get("EXPLAIN_JOBS", "300000"))
TENANTS = ["tenant-alpha", "tenant-beta", "tenant-gamma"]


def summarize(plan: dict[str, Any]) -> dict[str, Any]:
    stats = plan["executionStats"]
    stages: list[str] = []
    node: dict[str, Any] | None = plan["queryPlanner"]["winningPlan"]
    index = None
    while node:
        stages.append(node["stage"])
        index = node.get("indexName", index)
        node = node.get("inputStage") or (node.get("queryPlan") if "queryPlan" in node else None)
    return {
        "stages": " <- ".join(stages),
        "indexName": index,
        "nReturned": stats["nReturned"],
        "totalKeysExamined": stats["totalKeysExamined"],
        "totalDocsExamined": stats["totalDocsExamined"],
        "executionTimeMillis": stats["executionTimeMillis"],
    }


async def main() -> None:
    settings = Settings(mongo_db="scheduler_explain")
    client = make_client(settings)
    db = client[settings.mongo_db]
    await client.drop_database(settings.mongo_db)
    await ensure_indexes(db)
    now = await db_now(db)

    statuses = ["pending"] * 6 + ["succeeded"] * 3 + ["running"]
    batch: list[dict[str, Any]] = []
    parent = ObjectId()
    for i in range(N_JOBS):
        doc = build_job_doc(random.choice(TENANTS), JobCreate(type="echo", priority=random.randint(0, 9)), now)
        doc["status"] = random.choice(statuses)
        doc["run_at"] = now + timedelta(seconds=random.randint(-3600, 3600))  # about half are delayed
        if doc["status"] == "running":
            doc["lease_until"] = now + timedelta(seconds=random.randint(-5, 60))
        if i % 1000 == 0:
            doc["parents"] = [parent]
        batch.append(doc)
        if len(batch) == 10000:
            await db["jobs"].insert_many(batch)
            batch = []
    if batch:
        await db["jobs"].insert_many(batch)
    now = await db_now(db)

    claim = {
        "findAndModify": "jobs",
        "query": {"tenant_id": "tenant-gamma", "status": "pending", "run_at": {"$lte": now}},
        "sort": {"priority": -1, "run_at": 1, "_id": 1},
        "update": [{"$set": {"status": "running", "fence": {"$add": ["$fence", 1]}}}],
        "hint": "claim_order",
        "new": True,
    }
    reaper = {
        "findAndModify": "jobs",
        "query": {"status": "running", "lease_until": {"$lt": now}},
        "update": [{"$set": {"status": "pending"}}],
        "hint": "running_lease",
        "new": True,
    }
    children = {"find": "jobs", "filter": {"parents": parent, "tenant_id": "tenant-gamma"}, "projection": {"_id": 1}}
    ready_tenants = {"distinct": "jobs", "key": "tenant_id", "query": {"status": "pending", "run_at": {"$lte": now}}}

    print(f"collection: {await db['jobs'].estimated_document_count()} jobs\n")
    for name, cmd in (("ready tenants", ready_tenants), ("claim", claim), ("reaper", reaper),
                      ("children", children)):
        plan = await db.command({"explain": cmd, "verbosity": "executionStats"})
        print(f"== {name}: {json.dumps(cmd, default=str)}")
        print(json.dumps(summarize(plan), indent=2))
        print()
    await client.drop_database(settings.mongo_db)
    await client.close()


if __name__ == "__main__":
    asyncio.run(main())
