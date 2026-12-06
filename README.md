# Distributed Job Scheduler

FastAPI + MongoDB job scheduler with leases, fencing tokens, weighted fair scheduling, retries/DLQ,
DAG dependencies and cron. See `ARCHITECTURE.md` and `DECISIONS.md`.

## Run

```bash
docker compose up --build        # Mongo (replica set), seed, API on :8000, worker-1..3
```

Optional: `cp .env.example .env` to change settings. Every value has a safe default.

## Demo tenants

| Tenant | Weight | X-API-Key |
|---|---|---|
| tenant-alpha | 1 | `demo-alpha-key-change-me` |
| tenant-beta | 1 | `demo-beta-key-change-me` |
| tenant-gamma | 3 | `demo-gamma-key-change-me` |

Demo keys only. Set `SEED_KEY_*` in `.env` for anything else. Keys are stored hashed.

```bash
curl -s localhost:8000/health
curl -s -H 'X-API-Key: demo-alpha-key-change-me' localhost:8000/me
```

## Tests

```bash
docker compose run --rm --build tests      # or: make test
```

## Kill a worker (crash recovery)

```bash
docker compose kill -s SIGKILL worker-2
```

*(Full README — test map, assumptions, limitations — in the final milestone.)*
