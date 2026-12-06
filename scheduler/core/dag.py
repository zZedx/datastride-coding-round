"""Job dependencies: cycle detection, creation order, and what happens to children when a parent ends.

Storage: each child keeps `parents` (never changes) and `waiting_on` (parents not yet succeeded).
Children of P are found with the multikey index `children_by_parent` on `parents`.

Every terminal transition runs in a transaction together with its effect on the children, so a
crash can't leave a child blocked forever (see scheduler.core.finish).
"""

from __future__ import annotations

from collections import deque
from typing import Any

from bson import ObjectId
from pymongo.asynchronous.client_session import AsyncClientSession

from scheduler.db import Db

WHITE, GRAY, BLACK = 0, 1, 2


def find_cycle(graph: dict[str, list[str]]) -> list[str] | None:
    """Iterative DFS with colors over `node -> nodes it depends on`. O(V + E).

    Returns one loop as a path that starts and ends on the same node (e.g. [a, b, c, a]), or None.
    GRAY = on the current DFS path; meeting a GRAY node again closes a loop.
    """
    color = {node: WHITE for node in graph}
    for start in graph:
        if color[start] != WHITE:
            continue
        color[start] = GRAY
        path = [start]
        stack = [iter(graph[start])]
        while stack:
            nxt = next(stack[-1], None)
            if nxt is None:
                color[path.pop()] = BLACK
                stack.pop()
                continue
            if nxt not in color:  # external job id, not part of this graph
                continue
            if color[nxt] == GRAY:
                return path[path.index(nxt):] + [nxt]
            if color[nxt] == WHITE:
                color[nxt] = GRAY
                path.append(nxt)
                stack.append(iter(graph[nxt]))
    return None


def topo_order(graph: dict[str, list[str]]) -> list[str]:
    """Parents before children (DFS post-order). Call only after find_cycle returned None."""
    seen: set[str] = set()
    order: list[str] = []
    for start in graph:
        if start in seen:
            continue
        seen.add(start)
        stack = [(start, iter(graph[start]))]
        while stack:
            node, it = stack[-1]
            nxt = next(it, None)
            if nxt is None:
                order.append(node)
                stack.pop()
            elif nxt in graph and nxt not in seen:
                seen.add(nxt)
                stack.append((nxt, iter(graph[nxt])))
    return order


def initial_state(
    parent_status: dict[ObjectId, str], policy: str, cascade_canceled: set[ObjectId]
) -> tuple[str, list[ObjectId], ObjectId | None]:
    """Status, waiting_on and canceled_by for a new child, given its parents' current statuses."""
    waiting: list[ObjectId] = []
    for pid, status in parent_status.items():
        if status == "succeeded":
            continue
        if pid in cascade_canceled:  # parent canceled by a cascade in this same request
            return "canceled", [], pid
        if status in ("dead", "canceled"):
            if policy == "cancel":
                return "canceled", [], pid
            if policy == "continue":
                continue
        waiting.append(pid)  # not finished yet, or failed with policy "hold"
    return ("blocked" if waiting else "pending"), waiting, None


# ------------------------------------------------------------------ effects on children

async def release_children(db: Db, parent_id: ObjectId, session: AsyncClientSession) -> int:
    """Parent succeeded (or failed with policy continue): drop it from each child's waiting_on.

    One update per child, inside the parent's transaction. Only the update that empties waiting_on
    flips the child to pending, so with parents finishing together the child is unblocked exactly
    once. Two parents' transactions touching the same child conflict and one retries.
    """
    res = await db["jobs"].update_many(
        {"parents": parent_id, "waiting_on": parent_id, "status": "blocked"},
        [
            {"$set": {"waiting_on": {"$setDifference": ["$waiting_on", [parent_id]]}}},
            {
                "$set": {
                    "status": {"$cond": [{"$eq": [{"$size": "$waiting_on"}, 0]}, "pending", "blocked"]},
                    "unblock_count": {"$add": [{"$ifNull": ["$unblock_count", 0]},
                                               {"$cond": [{"$eq": [{"$size": "$waiting_on"}, 0]}, 1, 0]}]},
                    "updated_at": "$$NOW",
                }
            },
        ],
        session=session,
    )
    return res.modified_count


async def _release_one(db: Db, child_id: ObjectId, parent_id: ObjectId, session: AsyncClientSession) -> None:
    await db["jobs"].update_one(
        {"_id": child_id, "waiting_on": parent_id, "status": "blocked"},
        [
            {"$set": {"waiting_on": {"$setDifference": ["$waiting_on", [parent_id]]}}},
            {"$set": {"status": {"$cond": [{"$eq": [{"$size": "$waiting_on"}, 0]}, "pending", "blocked"]},
                      "unblock_count": {"$add": [{"$ifNull": ["$unblock_count", 0]},
                                                 {"$cond": [{"$eq": [{"$size": "$waiting_on"}, 0]}, 1, 0]}]},
                      "updated_at": "$$NOW"}},
        ],
        session=session,
    )


async def on_parent_failed(db: Db, parent: dict[str, Any], session: AsyncClientSession) -> list[ObjectId]:
    """Parent ended dead or canceled. Apply each waiting child's on_parent_failure.

    cancel   -> the child and all its descendants become canceled (BFS, visited set)
    hold     -> nothing; the child stays blocked until the parent is replayed and succeeds
    continue -> treat the parent as done (same as success for that child)
    Returns the ids canceled by the cascade.
    """
    parent_id = parent["_id"]
    to_cancel: list[tuple[ObjectId, ObjectId]] = []
    async for child in db["jobs"].find(
        {"parents": parent_id, "waiting_on": parent_id, "status": "blocked"},
        {"_id": 1, "on_parent_failure": 1},
        session=session,
    ):
        policy = child.get("on_parent_failure", "cancel")
        if policy == "continue":
            await _release_one(db, child["_id"], parent_id, session)
        elif policy == "cancel":
            to_cancel.append((child["_id"], parent_id))
    return await cascade_cancel(db, to_cancel, root=parent_id, session=session)


async def cascade_cancel(
    db: Db, start: list[tuple[ObjectId, ObjectId]], root: ObjectId, session: AsyncClientSession
) -> list[ObjectId]:
    """BFS from `start` [(job, parent that caused it)]. Each job is visited once (visited set), and the
    update only matches blocked/pending jobs, so a job with two canceled parents is canceled once.
    The search ends because the graph has no loops and every job is visited at most once."""
    visited: set[ObjectId] = set()
    canceled: list[ObjectId] = []
    queue = deque(start)
    while queue:
        job_id, cause = queue.popleft()
        if job_id in visited:
            continue
        visited.add(job_id)
        res = await db["jobs"].update_one(
            {"_id": job_id, "status": {"$in": ["blocked", "pending"]}},
            # Pipeline form: "$$NOW" is only evaluated inside an aggregation-pipeline update.
            [{"$set": {"status": "canceled", "canceled_by": cause, "cancel_root": root,
                       "waiting_on": {"$literal": []}, "finished_at": "$$NOW", "updated_at": "$$NOW"}}],
            session=session,
        )
        if res.modified_count:
            canceled.append(job_id)
        else:
            # Already running (possible below a `continue` edge): ask its worker to stop.
            await db["jobs"].update_one(
                {"_id": job_id, "status": "running"},
                {"$set": {"cancel_requested": True, "canceled_by": cause, "cancel_root": root}},
                session=session,
            )
        async for grandchild in db["jobs"].find(
            {"parents": job_id, "status": {"$in": ["blocked", "pending", "running"]}}, {"_id": 1}, session=session
        ):
            if grandchild["_id"] not in visited:
                queue.append((grandchild["_id"], job_id))
    return canceled


async def after_terminal(db: Db, doc: dict[str, Any] | None, session: AsyncClientSession) -> None:
    """Run inside the same transaction as the write that ended the job."""
    if doc is None:
        return
    if doc["status"] == "succeeded":
        await release_children(db, doc["_id"], session)
    elif doc["status"] in ("dead", "canceled"):
        await on_parent_failed(db, doc, session)
