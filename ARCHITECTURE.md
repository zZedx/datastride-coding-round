# Architecture

The first draft was written before the build (milestone 1) and was updated as the code changed.
DSA.md has the algorithms and the explain() proof. DECISIONS.md has the choices and what the AI got wrong.

## 1. Parts and flow

```mermaid
flowchart LR
    C[Client] -- "HTTP + X-API-Key" --> API["API (FastAPI) :8000"]
    API -- "insert / read / cancel / replay" --> M[("MongoDB rs0 (single-node replica set)<br/>jobs · tenants · schedules · scheduler_state")]
    subgraph W["worker-1 / worker-2 / worker-3 (separate processes, same code)"]
      direction TB
      R["reaper step<br/>(expired leases)"] --> CL["fair pick + atomic claim"] --> H["handler + heartbeat<br/>(fenced writes)"]
      K["cron loop<br/>(due schedules)"]
    end
    W <--> M
```

```
client           API                      MongoDB                         worker
  | POST /jobs --> | validate, insert -----> jobs{pending, fence 0}         |
  | <-- 201 id ----|                                                        |
  |                |                        distinct ready tenants  <----- | fair pick (V, pass)
  |                |                        findOneAndUpdate claim  <----- | status running, fence 1, lease = $$NOW+30s
  |                |                        heartbeat (fenced)      <----- | every 10s: lease = $$NOW+30s
  |                |                        txn{ succeeded+result,  <----- | fenced: fence=1, running, lease_until > $$NOW
  |                |                             unblock children }        |
  | GET /jobs/id ->| read (tenant-scoped) -> {succeeded, result}           |
```

Workers never talk to each other or to the API. MongoDB is the only shared state. Each worker
process runs two asyncio tasks: the claim loop (reap, claim, execute) and the cron loop.

## 2. Data model

| Collection | What is in it |
|---|---|
| `tenants` | `_id`, name, weight, `api_key_hash` (SHA-256), `pass` (fair-queue position) |
| `scheduler_state` | `{_id: "vtime", value}`: global virtual time V |
| `jobs` | tenant_id, type, payload, priority, status, run_at, attempts / max_attempts, timeout_seconds, **fence**, lease_until, worker_id, cancel_requested, result, errors (last 10: at, attempt, worker_id, fence, message), parents / waiting_on / on_parent_failure / canceled_by / cancel_root, idempotency_key + request_hash, outcome_fence, schedule_id / schedule_tick, workflow_id, timestamps |
| `schedules` | tenant_id, cron, job_template, enabled, next_run_at, last_tick_at |

| Index | Query it serves |
|---|---|
| `claim_order` `{tenant_id, status, priority:-1, run_at, _id}` | the claim (one seek, already in order) |
| `ready_tenants` `{status, tenant_id, run_at}` | which tenants have a ready job (covered DISTINCT_SCAN) |
| `running_lease` `{lease_until}` partial `status: running` | reaper: expired leases only |
| `children_by_parent` `{parents}` multikey | children of a job (unblock, cascade, GET /jobs/{id}) |
| `idempotency` `{tenant_id, idempotency_key}` unique partial | Idempotency-Key, and cron's one-job-per-tick |
| `list_all`, `list_by_status`, `list_by_type`, `list_by_status_type` | `GET /jobs` / `GET /dlq` cursor pages (newest `_id` first) |
| `tenants.api_key` unique, `schedules.due_schedules`, `schedules_by_tenant` | auth, cron, schedule listing |

**Millions of jobs:** a claim is one seek into one tenant's `pending` range of `claim_order`. Delayed
jobs are skipped by index bounds, and finished jobs are in other `status` ranges. On 300k jobs, the
explain shows 1 key and 1 document examined. **Fairness state** is one number per tenant plus V,
kept in Mongo because 3 processes must agree on it. Per-process memory would diverge.

## 3. The claim

```js
db.jobs.findOneAndUpdate(
  { tenant_id: T, status: "pending", run_at: { $lte: dbNow } },
  [ { $set: { status: "running", fence: { $add: ["$fence", 1] }, attempts: { $add: ["$attempts", 1] },
              lease_until: { $add: ["$$NOW", leaseMs] }, worker_id: W, started_at: "$$NOW", updated_at: "$$NOW" } } ],
  { sort: { priority: -1, run_at: 1, _id: 1 }, hint: "claim_order", returnDocument: "after" })
```

**Why two workers can't both win:** filter and update run as one atomic write on one document.
If two workers target the same job, the second one's write re-checks the filter after the first
commits, sees `status: "running"`, and moves on to the next matching document. Tested with 50
concurrent claimers, 20 rounds: every job claimed exactly once.

**Answer lost on the network:** the driver retries `findAndModify` once as a retryable write. The
server recognizes the transaction number and returns the original result, so the claim is not
applied twice. If that also fails, the job stays `running` with a lease nobody renews. It expires,
and the reaper counts it as a failed attempt and retries with backoff. That costs one attempt but
loses nothing.

## 4. Leases and fencing

Timeline: **claim** (fence n, `lease_until = $$NOW + 30s`) → **heartbeat** every 10s, a fenced
write that sets `lease_until = $$NOW + 30s` → **finish** (fenced write). If the heartbeats stop, the
lease **expires**, and the **reaper step** that every worker runs before claiming moves the job, in
one `findOneAndUpdate` with no read before it, to `pending` (with backoff), `dead` (out of attempts)
or `canceled` (cancel requested). The next **claim** gets fence n+1. No separate cleanup process
exists, so this works with one worker alive.

**Every** worker write (heartbeat, success, failure, release) filters on
`{_id, fence: n, status: "running", $expr: {$gt: ["$lease_until", "$$NOW"]}}`. Success and failure
also require `cancel_requested: false`. The check is inside the update, so it is atomic. No match
means nothing is written, the worker gets `LeaseLost`, cancels its handler and throws the result
away.

**Zombie, step by step:** (1) A claims with fence 1, then freezes (GC pause, `docker compose pause`).
(2) The lease passes `lease_until` on the DB clock. Even if nobody had reclaimed it yet, A's writes
would now fail on `$expr` (a fix from review). (3) A live worker's reaper sets the job to `pending`.
(4) B claims with fence 2 and succeeds. (5) A wakes. Its heartbeat and its success or failure, all
with fence 1, match nothing and are rejected. B's result stays. This is shown by
`tests/test_leases_and_fencing.py` and by `scripts/demo.py zombie` against real containers.

**Database blips during a write:** the worker retries the fenced write with backoff. If a retry
matches nothing, it reads `outcome_fence`: if it equals its own token, its earlier write did land.
It stops retrying once its monotonic timer says the lease must be gone.

## 5. Time

Every "now" comes from MongoDB. Inside updates it is `$$NOW`: the lease end, retry time and
timestamps. For index-driven filters (claim, reaper, cron) it is `hello.localTime`, read just before
the operation, so it is never later than the server clock at execution and a lease is never
reclaimed early. Fenced writes check `$$NOW` inside `$expr`. A worker's wall clock is never used. If
a worker clock is 60 s fast, nothing changes; if 60 s slow, nothing changes either. Tested by running
a real worker under libfaketime at +60s and -60s: it neither reclaims a live lease early nor waits a
minute to reclaim an expired one. The worker uses `time.monotonic()` only for the per-job
`timeout_seconds`, the heartbeat watchdog ("no successful heartbeat for a full lease, so stop") and
the drain timer.

## 6. Fairness

Virtual time (stride scheduling). Each tenant has a position (`pass`) that moves forward by
1/weight every time it gets a job. Each claim serves the tenant with a ready job whose position,
lifted to the global virtual time V, is lowest. With weights 1, 1, 3 the cycle is A, B, C, C, C, so
20/20/60 (worked example in DSA.md). A tenant that was idle comes back at V, level with the others,
so it can't cash in saved credit. Priority is used only after the tenant is chosen.

**What the database costs us:** about 4 extra small round trips per claim, and two hot documents (V,
and each busy tenant's row) that every claim writes. Concurrent workers can pick the same tenant
from one snapshot, which gives short bursts. The accounting stays exact, so the next picks correct
it. Throughput is bounded by single-document write rate on V, which is fine for 3 workers. At scale,
see §10.

## 7. Retries and the DLQ

**Failure** means the handler raised, it ran past `timeout_seconds` (default 300, measured by the
worker's monotonic clock, after which it stops heartbeating), or the lease expired (crash or freeze).
**Delay** before attempt N+1 is `min(cap, base · 2^(N-1))` times a random factor in [0.5, 1]. Defaults:
base 2 s, cap 300 s, jitter minimum 0.5, all from env. It is computed inside the same update with
`$rand`, and `last_failed_at` is stored so the exact delay can be checked. **DLQ:** `PermanentError`
goes to `dead` immediately; otherwise the job dies when `attempts == max_attempts`. The last 10
errors are kept with time, worker, attempt, fence and message. **Replay** (`POST /dlq/{id}/replay`) is
one conditional update `dead → pending` that sets attempts to 0 and run_at to now. The error history
and the fence are kept, and the fence keeps growing. A second replay finds it not `dead` and gets 409,
with no extra work. Children on `hold` continue when the replayed parent succeeds.

## 8. DAG and cascade

Stored on the child: `parents` (fixed) and `waiting_on` (shrinks). Children are found with the
`children_by_parent` index. Loops in a workflow are found by DFS with colors in O(V+E) and reported
as `a -> b -> c -> a`; the whole workflow is inserted in one transaction. **Unblock exactly once:**
every terminal write runs in a transaction with its effect on the children. Success removes the
parent from each child's `waiting_on` (`$setDifference`) and flips the child to `pending` only when
the list becomes empty. Parents finishing together conflict on the child document, so one transaction
retries on the new state. **Child created while its parent is finishing:** creating a child also
writes each parent (`$inc child_count`) in the same transaction. That makes it conflict with the
parent's finishing transaction, so either the child sees the parent `succeeded` and doesn't wait,
or the parent sees the child and unblocks it. Tested in 20 rounds of the exact race. **Cascade:**
on dead or canceled, whether from a worker, the reaper, a heartbeat or the cancel API, children apply
`on_parent_failure`: `cancel` runs a BFS with a visited set and cancels every blocked or pending
descendant once, recording `canceled_by`; `hold` waits for a replay; `continue` releases the child.

## 9. Failure halfway

| What dies | State left in MongoDB | Recovery |
|---|---|---|
| Worker, mid-job | job `running`, lease not renewed | After the lease ends, any worker's reaper moves it (one update, in a transaction with the cascade): `pending` with backoff (the attempt counts), or `dead`. Its late writes are rejected by the fence and lease check. |
| Worker, between claim and fairness charge | job `running`, tenant not charged | The job runs normally, or is reaped as above. The tenant got one free job (known gap, DSA.md). |
| API, after saving a job but before replying | the job exists | The client retries with the same Idempotency-Key and gets the same job (200). Without a key a retry creates a second job, which is documented. |
| API, mid-workflow | nothing | The workflow is one transaction; an uncommitted transaction is rolled back. |
| Cron loop, after choosing a tick but before creating the job | `next_run_at` still due | The next pass by any worker creates the job for the latest due tick. |
| Cron loop, after creating the job but before advancing `next_run_at` | job exists, `next_run_at` still due | The next pass re-inserts with the same key (duplicate, ignored) and advances. |
| MongoDB briefly | (nothing new) | The API answers 503. Workers and the cron loop back off and retry, and fenced result writes retry until the lease must be gone. The containers also have `restart: unless-stopped`. |

## 10. Running it on AWS, and scaling

- **Where:** API and workers as two ECS Fargate services from the same image (API behind an ALB);
  MongoDB Atlas (multi-AZ replica set). The code relies on pipeline updates, `$$NOW`, `$rand`,
  transactions and partial indexes. I have not checked DocumentDB's support for all of these, so Atlas
  is the safe choice.
- **Secrets:** the Mongo URI and credentials come from AWS Secrets Manager as ECS task secrets.
  Nothing is baked into images. API keys are stored hashed. Add TLS at the ALB and auth+TLS on Mongo,
  neither of which the local compose has.
- **Deploys without losing jobs:** ECS sends SIGTERM. The worker stops claiming, drains its job
  (`WORKER_DRAIN_SECONDS`, with ECS `stopTimeout` set above it), and gives the lease back if needed.
  Anything cut short is recovered by lease expiry, and fencing keeps an old task from writing late.
  Schema changes stay backward compatible for one release.
- **Autoscaling workers by queue depth:** publish a CloudWatch metric of ready jobs (and oldest
  ready age) per tenant, using the `ready_tenants` and `claim_order` indexes, and scale the worker
  service on it.
- **Monitoring:** structured logs with job id, tenant, worker and fence on each line (partly there
  now: the claim, finish and reaper log lines carry them). Metrics for claim rate, lease expiries,
  retries, DLQ size and wait time before start. Alarms on DLQ growth and on oldest-ready age.
- **100x:**
  - *Workers:* 300 workers polling and reaping every second means a lot of idle queries. Run the
    reaper every few seconds instead of every loop, and wake idle workers with a change stream
    instead of polling.
  - *Hot spot:* all workers race for the same first job of the chosen tenant, causing write
    conflicts. Claim with a small random skip or by priority bucket.
  - *Fairness:* the single V document and the per-tenant rows become the write hot spot. Claim in
    batches per decision, or split tenants into groups with their own V.
  - *Tenants:* the per-claim decision reads every ready tenant. Cache the order for a few hundred
    milliseconds, or keep an indexed "active tenants" set.
  - *Jobs:* indexes stay O(log N), but storage grows without limit. Add retention (a TTL on
    finished jobs and old idempotency keys) or archiving.
  - *Writes:* one primary eventually limits throughput. Shard `jobs` by `tenant_id`; the claim
    already targets one tenant, so it hits one shard.

## What I left out and what I would build next

- **Section 11 extras:** only `GET /metrics` (per-tenant JSON, one read-only aggregation) was
  built. No audit log, SSE, JSON logs, job cost, per-tenant concurrency caps or 429 rate limits.
  Next would be per-tenant rate limits, since flooding is only handled by fairness today.
- **Mongo auth and TLS** in compose. Mongo is only reachable on the private compose network today.
- **Retention:** TTL or archiving for finished jobs and idempotency keys, which are kept forever now.
- **Cascades** run in one transaction, so a huge descendant tree could hit transaction limits. A
  chain built job by job with `POST /jobs` has no depth limit.
- **Running descendants** reached by a cancel cascade only get `cancel_requested`. Their own
  children are handled when they finish.
- **`hold` children of a *canceled* parent** wait until someone cancels them, because only `dead`
  jobs can be replayed.
- **The free job** between claim and charge, and the attempt burned when a claim's reply is lost
  twice.
