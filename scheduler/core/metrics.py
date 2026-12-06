"""GET /metrics for the calling tenant, computed from MongoDB only (one aggregation, read-only).

Definitions:
  queue_depth         pending jobs whose run_at has passed (ready to claim now)
  delayed / blocked   pending jobs with a future run_at / jobs waiting on parents
  running             jobs currently leased
  claims_last_minute  jobs whose latest claim (started_at) was in the last 60 s
  retry_count         attempts beyond the first, summed over all jobs (sum of max(attempts-1, 0))
  lease_expiries      "lease expired" entries in the kept error history (last 10 per job)
  avg_wait_seconds    average started_at - run_at for jobs started in the last hour: how long a
                      ready job waited before a worker took it
"""

from __future__ import annotations

from datetime import timedelta
from typing import Any

from scheduler.core.reaper import LEASE_EXPIRED
from scheduler.db import Db, db_now


def _count(facet: list[dict[str, Any]]) -> int:
    return int(facet[0]["n"]) if facet else 0


async def tenant_metrics(db: Db, tenant_id: str) -> dict[str, Any]:
    now = await db_now(db)
    pipeline: list[dict[str, Any]] = [
        {"$match": {"tenant_id": tenant_id}},
        {"$facet": {
            "by_status": [{"$group": {"_id": "$status", "n": {"$sum": 1}}}],
            "ready": [{"$match": {"status": "pending", "run_at": {"$lte": now}}}, {"$count": "n"}],
            "claims": [{"$match": {"started_at": {"$gte": now - timedelta(seconds=60)}}}, {"$count": "n"}],
            "retries": [{"$group": {"_id": None, "n": {"$sum": {"$max": [{"$subtract": ["$attempts", 1]}, 0]}}}}],
            "expiries": [
                {"$unwind": "$errors"},
                {"$match": {"errors.message": LEASE_EXPIRED}},
                {"$count": "n"},
            ],
            "wait": [
                {"$match": {"started_at": {"$gte": now - timedelta(hours=1)}}},
                {"$group": {"_id": None, "ms": {"$avg": {"$subtract": ["$started_at", "$run_at"]}}}},
            ],
        }},
    ]
    result = [r async for r in await db["jobs"].aggregate(pipeline)][0]
    by_status = {row["_id"]: row["n"] for row in result["by_status"]}
    ready = _count(result["ready"])
    wait_ms = result["wait"][0]["ms"] if result["wait"] and result["wait"][0]["ms"] is not None else None
    return {
        "tenant_id": tenant_id,
        "as_of": now,
        "queue_depth": ready,
        "delayed": by_status.get("pending", 0) - ready,
        "blocked": by_status.get("blocked", 0),
        "running": by_status.get("running", 0),
        "succeeded": by_status.get("succeeded", 0),
        "dead": by_status.get("dead", 0),
        "canceled": by_status.get("canceled", 0),
        "claims_last_minute": _count(result["claims"]),
        "retry_count": _count(result["retries"]),
        "lease_expiries": _count(result["expiries"]),
        "avg_wait_seconds": None if wait_ms is None else round(max(0.0, wait_ms) / 1000, 3),
    }
