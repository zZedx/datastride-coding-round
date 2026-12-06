# Decision notes

Running log, updated each milestone.

## Things the AI got wrong

Each item says how it was found: **[review]** Kartik caught it reading the plan or code,
**[build]** it broke when run, **[test]** a test failed, **[check]** a manual check Kartik asked for.

1. **[review] Fenced writes didn't check the lease.** The AI's plan filtered worker writes on
   `{_id, fence, status: "running"}` only. A worker whose lease had expired, but whose job nobody had
   reclaimed yet, could still save a result. That breaks "a worker that lost its lease can never change
   the job". Fix: every fenced write also requires `lease_until > $$NOW` (DB time) in the same filter.
2. **[review] Reaper outcome not pinned to one update.** The plan left room for reading an expired job
   and then deciding pending/dead/canceled in a second step. A cancel landing in between could be lost.
   Fix: one `findOneAndUpdate` per expired job, with no read before it. The pipeline chooses the outcome
   from `cancel_requested` and `attempts` in the same write.
3. **[review] No retry on a dropped fenced write.** If Mongo blipped while a worker was saving the
   result, the plan would have crashed the worker or dropped the result. Fix: retry with capped backoff.
   If a retry matches nothing, check `outcome_fence` to tell "my earlier write landed" from "lease lost".
   Stop once the lease must be gone.
4. **[build] Docker build race (M1).** Not caught in review: the first `docker compose up --build`
   failed. The AI's compose file gave every service the same `image:` tag with its own `build:`, and
   parallel builds failed with `image already exists`. Fix: drop the shared tag. BuildKit's layer cache
   still builds once.
5. **[check] Mongo outage returned 500.** Found while running Kartik's "restart Mongo" check: an API
   call during the outage raised `ServerSelectionTimeoutError` into the catch-all handler and returned
   500. Fix: map `ConnectionFailure` to 503 `unavailable`, with a test that points the app at a dead
   Mongo. Also noted: the M1 worker stub doesn't touch Mongo after startup, so "workers survived" only
   proved startup retry. The in-loop retry is tested with the real loop in M3.
6. **[test] Server time came back without a timezone (M3).** `db_now()` read `hello.localTime` through
   `db.command()`, which ignores the client's `tz_aware=True`. So `POST /jobs` returned `run_at` and
   `created_at` with no timezone, and the M2 test passed only because it compared naive with naive.
   Found when the clock-skew test compared it with an aware lease time. Fix: pass the database's codec
   options, and a test now checks every returned timestamp carries a timezone.
7. **[test] AI-written tests had bugs (M3).** One `wait_until` lambda was garbled and never ran (spotted
   on re-read before running). The retry delay test inserted 30 jobs in one tenant, then expected the
   claim to pick the one it had just reset, but the claim correctly picks the oldest ready job. Both
   fixed. The test was wrong, not the claim.
8. **[test] Fair shares drifted under concurrency (M4).** V was moved to each claim's post-charge start
   tag. With 3+ concurrent claimers picking the same tenant from one snapshot, V ran ahead of the other
   backlogged tenants and erased their position: 1/1/3 came out 35/34/30. Fix: move V only to the tag
   the tenant was picked at. Kartik flagged the same thing in review. The 1/1/3 test now runs 5 rounds
   each with 1, 3 and 10 claimers.
9. **[test] `"$$NOW"` stored as a string (M5).** The cascade used a classic `{$set: {finished_at:
   "$$NOW"}}`. `$$NOW` is only evaluated in pipeline updates, so the literal string was stored, and the
   API then failed to serialize it. Fix: pipeline form, and a grep confirmed no other classic `$set`
   uses `$$NOW`.
10. **[review] Fairness probed idle tenants (M4).** Every claim tried a `findOneAndUpdate` on each idle
    tenant, and they sort first. Fix: one `distinct` on a new `{status, tenant_id, run_at}` index
    (DISTINCT_SCAN, 4 keys for 3 tenants on 300k jobs) gives the tenants with ready jobs, and only
    those are tried.
11. **[review] A failed charge stranded the claimed job (M4).** If `charge()` hit a Mongo error after
    the claim succeeded, `claim_next` raised, and the job stayed `running` with nobody running it until
    the lease burned an attempt. Fix: retry the charge briefly, then run the job uncharged.
12. **[review] Worker loop died on non-connection errors (M3).** Only `ConnectionFailure` was caught
    around the loop, so an `OperationFailure` or a bug in `execute` killed the process. Fix: catch
    everything around `execute`, log it, release the lease (fenced) and keep looping. The heartbeat
    loop also treats any `PyMongoError` as transient.
13. **[review] No index for `GET /jobs?type=` (M2).** Added `{tenant_id, type, _id}` and
    `{tenant_id, status, type, _id}`. A test checks the planner uses it.
14. **[review] Cascade only on worker failure (M5).** Kartik asked for the cascade to also run when the
    reaper or the cancel API ends a parent. That was already part of the M5 change in progress: every
    terminal write runs in a transaction with its effect on the children. Tests cover the reaper and
    API cancel paths.

15. **[explain] Reaper plan got worse after adding an index (M7).** After `ready_tenants
    {status, tenant_id, run_at}` was added, the reaper's explain went from 1 key / 1 doc to 101 / 101.
    The planner was trial-running both indexes that start with `status`. Fix: `hint` the claim
    (`claim_order`) and the reaper (`running_lease`). Both are back to 1 / 1 on 300k jobs.

16. **[review] The worker-error path never reached the DLQ (final review).** The fix in item 12
    released the lease with `release()`, which always sets `pending` and ignores `max_attempts`, so a
    job whose `execute` kept throwing would loop forever. The docstring, this file and the threat note
    all claimed it ended in the DLQ. Fix: record the run with the reaper's `failure_pipeline`
    (canceled / dead / pending with backoff) in a transaction with the cascade. A test checks a job
    that always breaks the worker ends `dead` after 3 attempts.

## Known gaps

- **Free job on a crash between claim and charge.** The claim and the fairness charge are two
  separate atomic writes, so the claim stays a single `findOneAndUpdate`. If a worker dies between
  them, or the charge keeps failing, that tenant got one job without paying for it. The effect is
  bounded (one job per crash) and noted in DSA.md.

## Key decisions

| Decision | Why |
|---|---|
| PyMongo async (`AsyncMongoClient`), not Motor | Motor is deprecated (May 2026). Native asyncio, so the heartbeat runs alongside the handler in one event loop. |
| Single-node replica set + transactions, only for multi-doc changes | Workflow all-or-nothing, and finish-parent + unblock-children atomically. The claim stays one `findOneAndUpdate`. |
| Virtual-time (stride) fair queueing | One number per tenant, one atomic update per claim. Clamping to V stops banked credit. |
| DB time only (`$$NOW`, `hello.localTime`) | Worker clocks may be off by 60 s. |
| API keys as SHA-256 | A deterministic hash allows an indexed lookup, and a fast hash is safe only for long random keys. The seeded demo keys are readable placeholders, not random tokens. Real deployments must set random keys (e.g. `openssl rand -hex 32`) via `SEED_KEY_*`. |
| Mongo port not published | Only reachable inside the compose network. Tests run in a compose container. |
| `/health` needs no API key | It is used by the Docker healthcheck. It shows nothing tenant-specific. |
| Idempotency via a unique index `(tenant_id, idempotency_key)`, insert first | No read-then-insert race. The index picks the single winner, losers return the stored job (200, `Idempotent-Replayed: true`). Same key with a different body gives 409. |
| Default priority 5 | The brief gives a range of 0-9 but no default. The middle leaves room to go up or down. |
| Unknown `type` gives 422, extra fields give 422 | Fail at the API instead of in a worker. Catches typos such as `delay`. |
| Job id is an ObjectId; malformed id gives 404 | Same answer as a missing or foreign id, so ids leak nothing. |
| Body over 4 MiB gives 413 (checks Content-Length) | Cheap flood guard. The per-payload 64 KB check is in the model. |
| Replay of a non-dead job gives 409 | The brief says so. It also makes a repeated replay safe: the second call changes nothing. |
| A worker error inside `execute` is a failed attempt | Recorded at once with the reaper's pipeline (pending with backoff, or dead when out of attempts). Refunding it would let a job that breaks every worker loop forever. |
| Workflow `depends_on` entries are local keys first, then existing job ids | One field. Anything that is neither is rejected with 422. |
| Bonus `/metrics` from one `$facet` aggregation, per tenant | Read-only and off the claim path. Counts come straight from `jobs`, so there are no counters to keep in sync. The cost is a scan of the tenant's jobs per call, which is fine for a dashboard poll but not for high-frequency scraping. |

## How work was checked

- **Each milestone:** the full suite with `docker compose run --rm tests`, against the real MongoDB
  (243 tests at the end). Concurrency tests repeat 20 times. Output was pasted at each milestone
  report.
- **Against the running stack:** 20 parallel curl requests with one Idempotency-Key (one job);
  `docker compose kill -s SIGKILL` mid-job (finished elsewhere, attempts = 2); a frozen worker via
  `docker compose pause` (zombie rejected); the 3 worker containers racing a due cron schedule (one
  job); Mongo stopped and started (503, then recovery without restarts).
- **explain()** on 300k jobs for the claim, ready-tenants, reaper and children queries.
- **Clean clone:** `git clone` into a new folder, `docker compose up --build`, then a demo key, a
  job, and `succeeded`.
- **Reviewer:** Kartik reviewed the plan and every milestone. His corrections are the [review]
  items above.
