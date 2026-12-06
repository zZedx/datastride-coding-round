# Architecture

Draft written before the build (milestone 1). Sections marked *(M7)* are completed at the end.

## 1. Parts and flow

```mermaid
flowchart LR
    C[Client] -- "X-API-Key, HTTP" --> API[FastAPI API :8000]
    API -- "insert job / read job" --> M[(MongoDB rs0<br/>jobs, tenants,<br/>schedules, scheduler_state)]
    subgraph W1[worker-1 process]
      L1[claim loop + heartbeat] --- R1[reaper step] --- K1[cron loop]
    end
    subgraph W2[worker-2 process]
      L2[claim loop + heartbeat] --- R2[reaper step] --- K2[cron loop]
    end
    subgraph W3[worker-3 process]
      L3[claim loop + heartbeat] --- R3[reaper step] --- K3[cron loop]
    end
    W1 <--> M
    W2 <--> M
    W3 <--> M
```

Life of a job:

1. `POST /jobs`: the API validates the body and inserts the job as `pending` (or `blocked` if it has
   unfinished parents) with `fence = 0`, `attempts = 0`. It returns 201 with the id.
2. A worker's loop reads DB time, picks a tenant by virtual-time fair queueing, and claims that tenant's
   best ready job with one `findOneAndUpdate`. That sets `running`, `fence+1`, `attempts+1` and
   `lease_until = $$NOW + lease`.
3. While the handler runs, the worker heartbeats every `lease/3` with a fenced write that extends
   `lease_until`.
4. On finish, the worker makes one fenced write: `succeeded` + result, or a failure (`pending` with
   backoff / `dead`). Children of a succeeded job are unblocked in the same transaction.
5. `GET /jobs/{id}` reads the stored status and result.

Workers never talk to each other. MongoDB is the only shared state.

## 2. Data model

| Collection | Contents |
|---|---|
| `tenants` | `_id`, name, weight, `api_key_hash` (SHA-256), `pass` (fair-queue virtual finish time) |
| `scheduler_state` | `{_id: "vtime", value}`: global virtual time, only grows (`$max`) |
| `jobs` | tenant_id, type, payload, priority, status, run_at, attempts, max_attempts, timeout_seconds, fence, lease_until, worker_id, cancel_requested, result, errors (last 10), parents, waiting_on, on_parent_failure, canceled_by, idempotency_key, timestamps |
| `schedules` | tenant_id, cron, job_template, enabled, next_run_at, last_tick_at |

| Index | Serves |
|---|---|
| `jobs {tenant_id:1, status:1, priority:-1, run_at:1, _id:1}` | the claim: equality, sort, then range |
| `jobs {lease_until:1}` partial `status:"running"` | reaper: expired leases only |
| `jobs {parents:1}` (multikey) | children of a job, for unblock and cascade |
| `jobs {tenant_id:1, idempotency_key:1}` unique partial | Idempotency-Key |
| `jobs {tenant_id:1, _id:-1}` and `{tenant_id:1, status:1, _id:-1}` | `GET /jobs` cursor pagination |
| `tenants {api_key_hash:1}` unique | auth lookup |
| `schedules {enabled:1, next_run_at:1}` | due schedules |

"Find the next job" stays fast with millions of jobs: the claim is an index seek into one tenant's
`pending` range, already in priority/run_at order, so it reads about one document no matter how many
jobs exist. Fairness state is one small document per tenant. It lives in Mongo because 3 workers share
it, and per-process memory would diverge.

## 3. The claim

```js
db.jobs.findOneAndUpdate(
  { tenant_id: T, status: "pending", run_at: { $lte: dbNow } },
  [ { $set: { status: "running", fence: { $add: ["$fence", 1] }, attempts: { $add: ["$attempts", 1] },
              lease_until: { $add: ["$$NOW", leaseMs] }, worker_id: W, started_at: "$$NOW", updated_at: "$$NOW" } } ],
  { sort: { priority: -1, run_at: 1, _id: 1 }, returnDocument: "after" })
```

Two workers can't both win: the filter and the update run as one atomic document write. The second
writer re-evaluates the filter, sees `status: "running"`, and moves on to the next document.
If the reply is lost on the network, the driver's retryable write replays it with the same transaction
number and the server returns the original result. If that also fails, the job stays `running` with a
lease nobody heartbeats, so it expires and is reclaimed as a failed attempt.

## 4. Leases and fencing

Timeline: claim (`fence = n`, lease = now+L) → heartbeat every L/3 (lease = now+L) → finish.
If heartbeats stop, after L the reaper step in any live worker moves the job back (one update per job).

Every write from a worker filters on
`{_id, fence: n, status: "running", $expr: {$gt: ["$lease_until", "$$NOW"]}}`.
That covers heartbeat, success, failure and release. An old token, a reclaimed job, or simply an
expired lease matches nothing, so nothing is written and the worker is told it lost the lease.

Zombie walk-through: A claims (fence 1) and freezes. The lease expires and the reaper sets `pending`
with backoff. B claims (fence 2) and succeeds. A wakes and sends success with fence 1. The filter fails
on `fence` (and `status`), so the write is rejected, and B's result stays.

## 5. Time

Every "now" comes from MongoDB: `$$NOW` inside updates, and `hello.localTime` for index-driven filters
(claim, reaper, cron). `hello.localTime` is read before the operation runs, so it is never later than
the server's clock at execution, and a lease is never reclaimed early. A worker's wall clock is never
used. `time.monotonic()` is used only for the per-job timeout and the heartbeat watchdog.

## 6. Fairness (virtual time / stride)

Each tenant has `pass`; global `V` is the virtual time of the latest claim. To pick: order tenants by
`max(pass, V)`, then try to claim from each in turn until one has a ready job. After a claim from tenant
`t`: `pass_t = max(pass_t, V) + STRIDE/weight_t`, and `V = max(V, start)`. Both are single atomic
updates, so concurrent claims each charge their tenant and no update is lost.
Weights 1, 1, 3 → strides 1, 1, 1/3 → in every 5 claims: A, B, C, C, C. *(Worked example and cost: M4/M7.)*

## 7. Retries and DLQ

Failure = the handler raised, the timeout passed, or the lease expired. Delay before attempt N+1 =
`min(cap, base·2^(N-1))` scaled by a random factor in `[0.5, 1]`, computed in the update with `$rand`.
No attempts left, or a `PermanentError`, means `dead` with the last 10 errors kept. Replay: `dead` →
`pending` with attempts 0. Fence and history are kept.

## 8. DAG and cascade

`parents` (immutable) and `waiting_on` (shrinks) are stored on the child. Children are found with the
`parents` index. Finishing a parent runs in a transaction that `$pull`s it from each child's
`waiting_on` and flips the child to `pending` only when the array becomes empty, so it unblocks exactly
once. Creating a child also writes the parent doc (`child_count`). That makes it conflict with a parent
finishing concurrently, so one transaction retries and the child can't miss the unblock. Cycle check:
DFS with colors, O(V+E). Cascade: BFS with a visited set.

## 9. Failure halfway *(M7)*

## 10. AWS and scaling *(M7)*

## What I left out *(M7)*
