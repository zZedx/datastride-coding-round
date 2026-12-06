# Distributed Job Scheduler

A multi-tenant job scheduler on FastAPI and MongoDB. It has lease-based claiming, fencing tokens,
weighted fair scheduling (virtual time), retries with backoff and jitter, a dead-letter queue,
DAG workflows with cascade, and cron schedules. MongoDB is the only shared state; there is no queue
library.

Docs: [ARCHITECTURE.md](ARCHITECTURE.md) (design, failure cases, AWS, 100x) ·
[DSA.md](DSA.md) (index vs heap, explain(), topo sort, fair queueing) ·
[DECISIONS.md](DECISIONS.md) (decisions, what the AI got wrong, how it was checked) ·
[AI transcript](datastride-coding-round-ai-transcript.txt) (the Claude Code session used to build this) ·
[demo screenshots](docs/demo/).

## Run it (one command)

```bash
docker compose up --build
```

This starts MongoDB (a single-node replica set that initiates itself; its port is not published),
a one-shot `seed` step that is safe to rerun, the API on **:8000** with a health check, and three
worker processes (`worker-1`, `worker-2`, `worker-3`). The API and workers wait for Mongo to be
healthy and retry if it drops.

Settings come from environment variables and all have safe defaults. To change them:
`cp .env.example .env`, edit, and run the command again. `.env` is git-ignored.

### Demo tenants

| Tenant | Weight | `X-API-Key` |
|---|---|---|
| tenant-alpha | 1 | `demo-alpha-key-change-me` |
| tenant-beta | 1 | `demo-beta-key-change-me` |
| tenant-gamma | 3 | `demo-gamma-key-change-me` |

These are local demo placeholders (`SEED_KEY_*` in `.env` overrides them). Keys are stored as
SHA-256 hashes.

```bash
K='X-API-Key: demo-alpha-key-change-me'
curl -s localhost:8000/health
curl -s -X POST localhost:8000/jobs -H "$K" -H 'Content-Type: application/json' \
     -d '{"type":"echo","payload":{"hello":"world"},"priority":7}'
curl -s localhost:8000/jobs/<id> -H "$K"           # status, attempts, result/errors, parents, children
curl -s 'localhost:8000/jobs?status=succeeded&limit=20' -H "$K"   # cursor pagination: &cursor=<next_cursor>
curl -s -X POST localhost:8000/workflows -H "$K" -H 'Content-Type: application/json' \
     -d '{"jobs":[{"key":"a","type":"echo"},{"key":"b","type":"echo","depends_on":["a"]}]}'
curl -s -X POST localhost:8000/schedules -H "$K" -H 'Content-Type: application/json' \
     -d '{"cron":"*/5 * * * *","job_template":{"type":"echo"}}'
```

OpenAPI docs are at `http://localhost:8000/docs`.

## API

| Endpoint | Notes |
|---|---|
| `POST /jobs` | `type` (echo, sleep, fail, flaky), `payload` (JSON ≤ 64 KB), `priority` 0–9 (default 5), `run_at` or `delay_seconds`, `max_attempts` 1–10 (default 3), `timeout_seconds` (default 300), `depends_on` [job ids], `on_parent_failure` cancel/hold/continue. `Idempotency-Key` header: 201 first time, then 200 with the same job; a different body gives 409. |
| `GET /jobs/{id}` | Another tenant's id, a missing id and a malformed id all give the same 404. |
| `GET /jobs` | `status`, `type`, `limit` (≤ 200), `cursor`. Newest first. |
| `POST /jobs/{id}/cancel` | pending/blocked → 200 `canceled` (and the cascade). running → 202 `cancel_requested`; the worker stops at its next heartbeat and the job ends `canceled`. Finished → 409. |
| `POST /workflows` | ≤ 500 jobs, `depends_on` uses local keys (or existing job ids). All or nothing. A loop gives 422 `dependency loop: a -> b -> a`. |
| `POST/GET /schedules`, `PATCH/DELETE /schedules/{id}` | 5-field UTC cron, a job template, and `enabled` on/off. |
| `GET /dlq`, `POST /dlq/{id}/replay` | Replaying a job that is not dead gives 409. |
| `GET /stats`, `GET /health`, `GET /me` | Counts by status; API and database up; which tenant a key is. |
| `GET /metrics` (bonus) | For the caller's tenant, as JSON (not Prometheus format): `queue_depth` (ready now), delayed, blocked, running, `claims_last_minute`, `retry_count`, `lease_expiries`, `avg_wait_seconds` (start minus run_at, last hour). One read-only aggregation. |

Every error has the same shape: `{"error": {"code", "message", "details"}}`. Bad input gives 422 with
the failing field in `message`. Mongo unreachable gives 503. A body over 4 MiB gives 413.

## Guarantee: at-least-once execution, at most one saved result

A handler **may run more than once**. A worker can freeze or lose the database after doing the
work, its lease expires, and another worker runs the job again. **At most one run can save a
result**: every write carries the fencing token from the claim and must match the current token,
`status = running`, and an unexpired lease (DB clock) in the same atomic update. A stale run's
result is thrown away.

**For handler authors:** make side effects idempotent. Use the job id (plus the attempt or fence
number if you need it) as an idempotency key toward external systems; upsert rather than insert;
check before you charge or send. Keep handlers `async` and cooperative: a CPU-bound or blocking
handler starves the heartbeat, and the job is then reclaimed. Raise `PermanentError` when a retry
can't help.

## Tests

```bash
docker compose run --rm --build tests     # or: make test
```

They run inside the compose network against the real MongoDB, in a separate database
(`scheduler_test`). Nothing is mocked for concurrency. There are 246 tests and they take
about 1.5 minutes. Concurrency tests repeat 20 rounds.

| File | Requirement it proves |
|---|---|
| `test_foundation.py` | 4.1 keys (401, hashed), `/health`, error format, idempotent seed, 503 when Mongo is down |
| `test_tenant_isolation.py` | Tenant isolation: read, cancel, list, replay of another tenant → 404; bad key → 401 on every endpoint |
| `test_idempotency.py` | Same `Idempotency-Key` ×20 at once → exactly one job (20 rounds); different body → 409 |
| `test_jobs_api.py` | Validation 422s, defaults, DB-time `delay_seconds`, cursor pagination, filters (+ type index), cancel 200/202/409, stats, DLQ replay |
| `test_claiming.py` | 50 concurrent claimers, every job claimed exactly once, none lost (20 rounds) |
| `test_leases_and_fencing.py` | Lease expiry (reclaimed after, not before), heartbeat, **zombie: heartbeat/success/failure with the old token rejected and B's result kept**, an expired-but-unreclaimed lease can't write, the token only grows |
| `test_worker_processes.py` | **Crash recovery** (real process SIGKILLed mid-job → finishes on another, attempts = 2), SIGTERM drain and release, **clock skew ±60 s** (real worker under libfaketime) |
| `test_cancel_and_failures.py` | Cancel of a running job blocks later writes; cancel racing the reaper (20 rounds); fenced write across a dropped connection (no double write); worker survives a Mongo outage and an unexpected error; `timeout_seconds` |
| `test_retries_and_dlq.py` | Backoff doubles and stays within jitter and cap; `PermanentError` skips retries; dead with error history; replay runs once, a second replay is 409, the fence keeps growing |
| `test_priority_and_delay.py` | Higher priority first, then oldest; a delayed job never starts early |
| `test_fairness.py` | 1/1/3 within 5 points over 1,000 claims (1, 3 and 10 claimers, 5 rounds); a late small tenant starts quickly; an idle tenant gets no burst; priority can't jump tenants; idle tenants are not probed; a failed charge doesn't strand the job |
| `test_dag.py` | Loop and self-loop 422 with the path; unknown or foreign references rejected, all or nothing; **3 parents finishing together → child unblocked exactly once (20 rounds)**; child created while its parent finishes (20 rounds); cascade cancel on a diamond (once); hold + replay; continue; cascade from the reaper and the cancel API |
| `test_metrics.py` | Bonus `/metrics`: queue depth, delayed, blocked, running, claim rate, retries, lease expiries, average wait; tenant-scoped |
| `test_cron.py` | 3 concurrent cron passes → one job per tick (20 rounds); 120 missed ticks → one catch-up; 3 real worker loops; disabled/deleted; validation; isolation |

**Tests I'm not fully sure are stable on a slow machine** (they passed every run here):
- `test_worker_processes.py` spawns real processes and waits on timers (1.5 s lease). A very slow CI
  box could run past its 10–20 s waits.
- `test_cancel_racing_the_reaper_*` uses a 50 ms lease and an 80 ms sleep to set up the race.
- `test_fairness.py` with 10 claimers: the algorithm is exact, but concurrent picks add small noise
  inside the 5-point band.
- `test_lease_expiry_*` and `test_expired_lease_cannot_write_*` use sub-second leases.

## Crash recovery and the demo

```bash
docker compose kill -s SIGKILL worker-2     # kill one worker on purpose
docker compose start worker-2               # bring it back
python3 scripts/demo.py all                 # normal, kill, zombie, fair, dlq, workflow (stdlib only)
docker compose run --rm tests python -m scripts.explain_claim   # explain() on 300k jobs
```

`kill` and `zombie` take about 45 s each with the default 30 s lease. For a faster recording, set
`LEASE_SECONDS=6` and `HEARTBEAT_SECONDS=2` in `.env`.

Screenshots of each scenario on the running stack (default 30 s lease), with the raw terminal output
next to each image, are in [`docs/demo/`](docs/demo/):

| Scenario | What it shows | Files |
|---|---|---|
| normal | a job runs and succeeds | [png](docs/demo/normal.png) · [txt](docs/demo/normal.txt) |
| kill | worker SIGKILLed mid-job; the job finishes on another worker with attempts = 2 | [png](docs/demo/kill.png) · [txt](docs/demo/kill.txt) |
| zombie | a frozen worker's late write is rejected by its fencing token; the new worker's result is kept | [png](docs/demo/zombie.png) · [txt](docs/demo/zombie.txt) |
| fair | weights 1/1/3 get 21% / 19% / 60% of the claims | [png](docs/demo/fair.png) · [txt](docs/demo/fair.txt) |
| dlq | retries with backoff end dead; replay runs it again; a second replay gets 409 | [png](docs/demo/dlq.png) · [txt](docs/demo/dlq.txt) |
| workflow | a loop is rejected with its path; a failed parent cascades (cancel), holds (hold) or continues | [png](docs/demo/workflow.png) · [txt](docs/demo/workflow.txt) |

## Assumptions (where the brief is silent)

- **Missed cron ticks:** after downtime, each schedule gets **one** catch-up job for the most recent
  missed tick, and the rest are skipped. Re-enabling a disabled schedule starts from the next tick
  (ticks while disabled are not "missed").
- **Lease expiry is a failed attempt:** backoff applies, and the job is dead when attempts run out.
  Every claim counts as an attempt, including one whose worker crashed, so a job that keeps killing
  workers ends in the DLQ.
- **SIGTERM:** stop claiming, finish the current job within `WORKER_DRAIN_SECONDS` (20 s; compose
  allows 30 s), otherwise give the lease back (pending at once; the attempt stays counted).
- **Cancel of a running job:** `cancel_requested` is set, success and failure writes are refused
  from then on, the next heartbeat ends the job as `canceled`, and if the worker is gone the reaper
  does it.
- **`on_parent_failure: cancel`** cancels the child **and all of its descendants**, whatever their
  own policy (the brief's wording). If a parent is already dead or canceled when a child is created,
  the child's policy applies immediately.
- **Default priority is 5.** "Waited longest" means the earliest `run_at` (the time it became
  eligible; a retry sets a new one).
- **Workflow `depends_on`** entries are local keys first, then existing job ids of the same tenant.
- **Unknown `type`** and unknown fields give 422. Payload is any JSON value up to 64 KB (compact
  UTF-8).
- **Malformed ids** give 404 like any missing id. `/health` needs no key (it is used by the
  container health check).
- **Idempotency keys and finished jobs are kept forever** (no TTL yet).
- **Worker count** is fixed at three named services so `docker compose kill -s SIGKILL worker-2`
  works. Add more by copying a `worker-N` block. Each worker's id is `WORKER_ID`.

## Failure and threat note

- **Flood / huge payloads:** 64 KB payload (422), 4 MiB body (413, by Content-Length), 500 jobs per workflow, 100 schedules per tenant; fairness stops starvation. *Not done:* per-tenant quotas and 429 rate limits.
- **Guessing ids:** every query is scoped to the caller's tenant, and foreign, missing and malformed ids all get the same 404.
- **Big or deep workflows, hidden loops:** 500-job cap, iterative DFS rejects any loop in O(V+E), cross-request loops are impossible. *Not done:* a depth cap on chains built with `POST /jobs`.
- **Poison job:** every claim counts an attempt (worker crash, worker error, lease expiry), so it ends `dead` after `max_attempts`; `timeout_seconds` stops hangs.
- **Retry after timeout:** `Idempotency-Key` + unique index returns the same job. Without the header a retry makes a duplicate (documented).
- **Slow / frozen / disconnected worker:** the fence + unexpired-lease check in every write rejects it; it drops its result.
- **Wrong clock:** only DB time is used for leases (tested ±60 s). A jump in the *database* clock would move every lease at once.
- **Stolen API key:** stored hashed. *Not done:* rotation or revocation API, scopes, TLS in local compose.
- **Cron storm:** at most once a minute, ≤ 100 schedules per tenant, one catch-up per schedule after downtime, still fair-scheduled. *Not done:* job quotas.
- **Broken parts:** Mongo down gives 503 and workers retry; a dead worker is handled by lease expiry. Mongo has **no auth** inside compose (its port is not published).

## Known limitations

- Of the section 11 extras only `/metrics` is built (JSON, per tenant). `lease_expiries` counts only the last 10 errors kept per job.
- **Free job:** a worker dying between the claim and the fairness charge gives that tenant one free
  job (DSA.md).
- **Lost claim reply:** if the reply to a claim is lost twice (once to the driver's retry), the job
  waits for its lease to expire and loses one attempt.
- **Cascade reaching running jobs:** a cascade that reaches an already-running descendant (possible
  below a `continue` edge) only sets `cancel_requested`.
- **`hold` under a canceled parent:** `hold` children of a *canceled* parent stay blocked until
  canceled by hand; only dead jobs can be replayed.
- **Handlers must be async:** a blocking handler stops the heartbeat, and the job gets reclaimed and
  run twice (the result is still saved once).
- **Retention:** there is no retention or TTL, so the `jobs` collection grows forever.
