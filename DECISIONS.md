# Decision notes

Running log, updated each milestone.

## Things the AI got wrong (caught in review)

1. **Fenced writes didn't check the lease.** The AI's plan filtered worker writes on
   `{_id, fence, status: "running"}` only. A worker whose lease had expired, but whose job nobody had
   reclaimed yet, could still save a result. That breaks "a worker that lost its lease can never change
   the job". Fix: every fenced write also requires `lease_until > $$NOW` (DB time) in the same filter.
2. **Reaper outcome not pinned to one update.** The plan left room for reading an expired job and then
   deciding pending/dead/canceled in a second step. A cancel landing in between could be lost.
   Fix: one `findOneAndUpdate` per expired job, with no read before it. The pipeline chooses the outcome
   from `cancel_requested` and `attempts` in the same write.
3. **No retry on a dropped fenced write.** If Mongo blipped while a worker was saving the result, the
   plan would have crashed the worker or dropped the result. Fix: retry with capped backoff. If a retry
   matches nothing, check `outcome_fence` to tell "my earlier write landed" from "lease lost". Stop once
   the lease must be gone.
4. **Docker build race (M1).** The first compose file gave every service the same `image:` tag with
   its own `build:`, and parallel builds failed with `image already exists`. Fix: drop the shared tag.
   BuildKit's layer cache still builds once.
5. **Mongo outage returned 500.** Found while running Kartik's "restart Mongo" check: an API call
   during the outage raised `ServerSelectionTimeoutError` into the catch-all handler and returned 500.
   Fix: map `ConnectionFailure` to 503 `unavailable`, with a test that points the app at a dead Mongo.
   Also noted: the M1 worker stub doesn't touch Mongo after startup, so "workers survived" only proved
   startup retry. The in-loop retry is tested with the real loop in M3.
6. **Server time came back without a timezone (M3).** `db_now()` read `hello.localTime` through
   `db.command()`, which ignores the client's `tz_aware=True`. So `POST /jobs` returned `run_at` and
   `created_at` with no timezone, and the M2 test passed only because it compared naive with naive.
   Found when the clock-skew test compared it with an aware lease time. Fix: pass the database's codec
   options, and a test now checks every returned timestamp carries a timezone.
7. **AI-written tests had bugs (M3).** One `wait_until` lambda was garbled and never ran. The retry
   delay test inserted 30 jobs in one tenant, then expected the claim to pick the one it had just
   reset, but the claim correctly picks the oldest ready job. Both fixed. The test was wrong, not the
   claim.

## Key decisions

| Decision | Why |
|---|---|
| PyMongo async (`AsyncMongoClient`), not Motor | Motor is deprecated (May 2026). Native asyncio, so the heartbeat runs alongside the handler in one event loop. |
| Single-node replica set + transactions, only for multi-doc changes | Workflow all-or-nothing, and finish-parent + unblock-children atomically. The claim stays one `findOneAndUpdate`. |
| Virtual-time (stride) fair queueing | One number per tenant, one atomic update per claim. Clamping to V stops banked credit. |
| DB time only (`$$NOW`, `hello.localTime`) | Worker clocks may be off by 60 s. |
| API keys as SHA-256 | Keys are random high-entropy tokens. A deterministic hash allows an indexed lookup. |
| Mongo port not published | Only reachable inside the compose network. Tests run in a compose container. |
| `/health` needs no API key | It is used by the Docker healthcheck. It shows nothing tenant-specific. |
| Idempotency via a unique index `(tenant_id, idempotency_key)`, insert first | No read-then-insert race. The index picks the single winner, losers return the stored job (200, `Idempotent-Replayed: true`). Same key with a different body gives 409. |
| Default priority 5 | The brief gives a range of 0-9 but no default. The middle leaves room to go up or down. |
| Unknown `type` gives 422, extra fields give 422 | Fail at the API instead of in a worker. Catches typos such as `delay`. |
| Job id is an ObjectId; malformed id gives 404 | Same answer as a missing or foreign id, so ids leak nothing. |
| Body over 4 MiB gives 413 (checks Content-Length) | Cheap flood guard. The per-payload 64 KB check is in the model. |
| Replay of a non-dead job gives 409 | The brief says so. It also makes a repeated replay safe: the second call changes nothing. |

## How work was checked

Each milestone: `docker compose run --rm tests` against real Mongo, plus a manual curl check against
the running stack. Output is pasted at each milestone stop.
