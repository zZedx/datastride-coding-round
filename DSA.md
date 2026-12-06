# DSA notes

The three ideas from section 6, as they are used in the code. N = jobs stored, T = tenants,
T_r = tenants that have a ready job right now, V/E = jobs/links in a workflow.

## 6.1 Picking the next job: a MongoDB compound index, not a heap

**Choice:** a compound index gives the order directly, and the claim is one `findOneAndUpdate` on
it. There is no in-memory heap. With 3 workers, three heaps would each hold a different, stale
copy, and two workers could pop the same job. Rebuilding a heap from the database on every claim
is just a slower index scan. The index *is* the shared priority queue.

**Order:** tenant by fair queueing (6.3) → inside the tenant, `priority` descending → `run_at`
ascending (the job that has been eligible longest; a retry sets `run_at` to its retry time) →
`_id` as the final tie-break.

**Index key** (`claim_order`): `{tenant_id: 1, status: 1, priority: -1, run_at: 1, _id: 1}`,
in Equality, Sort, Range order. The claim (`scheduler/core/leases.py::claim_for_tenant`):

```js
findOneAndUpdate({tenant_id: T, status: "pending", run_at: {$lte: dbNow}},
                 [ {$set: {status: "running", fence: +1, attempts: +1, lease_until: $$NOW + lease, ...}} ],
                 {sort: {priority: -1, run_at: 1, _id: 1}, hint: "claim_order"})
```

The bounds are `tenant_id=[T,T]`, `status=["pending","pending"]`, every priority from 9 down, and
`run_at ≤ now`. Delayed jobs (`run_at > now`) are skipped by index bounds, not read.

**Costs:**

| Operation | Cost | Notes |
|---|---|---|
| Add a job | O(k · log N) | one insert, k ≈ 10 index updates |
| Claim the next job | O(T_r · log N) | `distinct` over `ready_tenants` (one seek per ready tenant, covered), read T_r small tenant docs, sort T_r, then one claim seek O(log N) plus at most 10 priority-bucket seeks. Two single-document writes for fairness. **It does not grow with the number of waiting jobs** beyond log N. |
| Reclaim an expired lease | O(log R) per expired job | `running_lease` is a partial index on `lease_until` holding only running jobs (R ≤ number of workers). Plus the cascade to its children, if any. |

**explain() proof** (`docker compose run --rm tests python -m scripts.explain_claim`: 300,000
jobs across 3 tenants, half of them delayed, 10% running). Full output in `docs/explain_output.txt`:

```
== ready tenants: distinct tenant_id where {status: "pending", run_at <= now}
  stages: PROJECTION_COVERED <- DISTINCT_SCAN   index: ready_tenants
  nReturned 3, totalKeysExamined 4, totalDocsExamined 0
== claim: findAndModify {tenant_id: "tenant-gamma", status: "pending", run_at <= now}
          sort {priority: -1, run_at: 1, _id: 1}
  stages: UPDATE <- LIMIT <- FETCH <- IXSCAN    index: claim_order
  nReturned 1, totalKeysExamined 1, totalDocsExamined 1, executionTimeMillis 0
== reaper: findAndModify {status: "running", lease_until < now}
  stages: UPDATE <- FETCH <- IXSCAN             index: running_lease
  nReturned 1, totalKeysExamined 1, totalDocsExamined 1
== children: find {parents: P, tenant_id: T}
  stages: PROJECTION_SIMPLE <- FETCH <- IXSCAN  index: children_by_parent
```

No COLLSCAN anywhere. One finding: before `hint` was added, the reaper showed 101 keys / 101 docs.
The new `ready_tenants` index also starts with `status`, so the planner trial-ran both candidate
plans and the trial work was counted. Pinning the plan with `hint` brought it back to 1 / 1.

## 6.2 Topological sort and cycle detection

**Algorithm:** iterative depth-first search with three colors (`scheduler/core/dag.py::find_cycle`).
WHITE means not seen, GRAY means on the current path, BLACK means done. Reaching a GRAY node closes a
loop, and the loop path is the slice of the current path from that node: `a -> b -> c -> a`, or
`a -> a` for a self-dependency. Without a loop, the DFS post-order (`topo_order`) gives
parents-before-children, which is the order the workflow's jobs are built in. The DFS is
iterative, so a 500-deep chain can't hit Python's recursion limit.
**Cost:** O(V + E) time, O(V) memory.

Loops can only exist inside one request. A new job may depend on existing jobs, but an existing
job can never depend on a new one (ids are created by the server), so no loop can span requests.
`POST /jobs` with `depends_on` therefore needs no graph search.

**Children without a scan:** every child stores `parents: [ids]`, which never changes, and the
multikey index **`children_by_parent` `{parents: 1}`** answers "children of P" (IXSCAN above).
The child also keeps `waiting_on`, the parents that have not succeeded yet.

**Unblock exactly once:** when a parent succeeds, its transaction runs one update per child:
`waiting_on = $setDifference(waiting_on, [P])`, and the status flips to `pending` only if the
result is empty. Two parents finishing together on two workers both write the same child, so
their transactions conflict and one retries on the new state. Only the update that empties the
list flips it, and a test (20 rounds, 3 parents) checks `unblock_count == 1`.

**Cascading cancel** (`cascade_cancel`): BFS from the failed parent's waiting children.
- *Never the same job twice:* a `visited` set. A job with two canceled parents is reached twice but
  processed once. The update also only matches `blocked`/`pending`, so even a retried transaction
  cannot cancel twice.
- *Why it stops:* the graph has no loops and each job enters `visited` once, so the BFS does at most V
  steps and E index lookups.
- Each canceled job records `canceled_by` (the parent that caused it) and `cancel_root` (the
  original failure).

## 6.3 Fair queueing: virtual time (stride scheduling / start-time fair queueing)

**State** (MongoDB, shared by every worker): `tenants.pass` is a tenant's virtual finish time, and
`scheduler_state.vtime` (V) is global virtual time. One job costs `STRIDE / weight` units, with
`STRIDE = 1,000,000` integers so there is no float drift.

**Pick:** among tenants **with a ready job**, take the lowest `tag = max(pass, V)` (ties by id),
and claim its best job. **Charge** (one atomic pipeline update): `pass = max(pass, V) + STRIDE/weight`,
then `V = $max(V, tag the tenant was picked at)`. Code: `scheduler/core/fairness.py`.

**Worked example**, weights A=1, B=1, C=3 (strides 1, 1, 1/3), all backlogged:

| claim | tags A / B / C | picked | after |
|---|---|---|---|
| 1 | 0 / 0 / 0 | A (tie → id) | A=1 |
| 2 | 1 / 0 / 0 | B | B=1 |
| 3 | 1 / 1 / 0 | C | C=1/3 |
| 4 | 1 / 1 / 1/3 | C | C=2/3 |
| 5 | 1 / 1 / 2/3 | C | C=1 |
| 6–10 | repeats one level up | A, B, C, C, C | all = 2 |

That is 10 claims: A 2, B 2, C 6, so 20% / 20% / 60%.

**Why shares follow weights:** each claim moves a tenant forward by 1/weight, and the scheduler
always serves the tenant furthest behind. All backlogged tenants therefore stay within one stride of
each other. After n claims, tenant i has had about `n · w_i / Σw`, off by at most about one job. This
holds every round, not just on average, which is why weighted random choice is not enough.
Tested: 1/1/3 is within 5 points over 1,000 claims, with 1, 3 and 10 concurrent claimers, 5 rounds each.

**No banked credit:** an idle tenant's `pass` stays where it stopped while V keeps moving. When it
comes back, its tag is `max(pass, V) = V`: it is level with the others, not far ahead. It starts
promptly, which is the "late small tenant" case, and can't burst. In the test, a tenant returning
after 500 claims gets 15–25% (ideal 20%) of the next 200 claims, never the ~100% it would get without
the clamp.

**Atomic shared state and two workers at once:** both writes are single-document atomic updates
(`$max`, `$add` in a pipeline). If two workers charge the same tenant at the same moment, both
increments apply, because MongoDB serializes writes to one document. There are no lost updates and
the accounting is exact. Both may have picked from the same snapshot, which gives that tenant a
short burst that the next picks correct. One subtlety found by the tests: V must move to the tag the
tenant was *picked at*, not to its post-charge start tag. Otherwise concurrent picks of one tenant
push V past every other backlogged tenant and erase their earned position (1/1/3 drifted to
35/34/30 with 3+ claimers). The picked tag is never above any backlogged tenant's current pass, so
only idle tenants are lifted.

**Cost of one decision:** one covered DISTINCT_SCAN (O(T_r · log N), about T_r keys), read T_r tenant
docs, sort O(T_r log T_r), one claim, two small writes, so **O(T_r log N)**. Idle tenants cost
nothing; that was a review fix, since earlier every claim probed every idle tenant. *Better than
O(T)?* One could get O(log T) with an "active tenants" collection indexed on tag. But a tenant
becomes ready when time passes (delayed jobs, retries), with no write to hook, so membership would
need a maintained `next_ready_at` per tenant, recomputed on every claim. For tens to hundreds of
tenants the current cost is a few small reads, so it is acceptable. See ARCHITECTURE.md §10 for 100x.

**What keeping this in the database costs:** 4 extra round trips per claim (distinct, tenants,
V, charge) and two hot documents. `scheduler_state.vtime` is written by every claim, and each
tenant document by every claim for that tenant. This caps claim throughput at what one primary can
do for those writes, which is fine for 3 workers and is the first thing to shard at scale.

**Known gap:** the claim and the charge are two separate atomic writes, so that the claim stays
one `findOneAndUpdate`. If a worker dies between them, or the charge keeps failing (it retries 3
times, then the job runs anyway so it is never stranded), that tenant gets **one free job**. The
error is bounded by one job per crash and doesn't build up, because the passes stay exact
afterwards.
