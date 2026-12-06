"""Demo scenarios against the running stack (docker compose up --build), for the recording.

    python3 scripts/demo.py normal      # a job runs and succeeds
    python3 scripts/demo.py kill        # SIGKILL the worker mid-job; the job finishes on another worker
    python3 scripts/demo.py zombie      # freeze a worker past its lease; its late writes are rejected
    python3 scripts/demo.py fair        # weights 1/1/3 share the workers ~20/20/60
    python3 scripts/demo.py dlq         # retries with backoff end in the DLQ; replay runs it again
    python3 scripts/demo.py workflow    # a failed parent: cancel / hold / continue children
    python3 scripts/demo.py all

Only the Python standard library is needed. With the default 30 s lease, kill and zombie take ~45 s.
"""

from __future__ import annotations

import json
import subprocess
import sys
import time
import urllib.error
import urllib.request
from typing import Any

API = "http://localhost:8000"
KEYS = {"alpha": "demo-alpha-key-change-me", "beta": "demo-beta-key-change-me", "gamma": "demo-gamma-key-change-me"}


def call(method: str, path: str, body: Any = None, tenant: str = "alpha") -> Any:
    data = json.dumps(body).encode() if body is not None else None
    req = urllib.request.Request(API + path, data=data, method=method,
                                 headers={"X-API-Key": KEYS[tenant], "Content-Type": "application/json"})
    try:
        with urllib.request.urlopen(req) as r:
            return json.load(r)
    except urllib.error.HTTPError as e:
        return {"http_status": e.code, **json.load(e)}


def wait_for(path: str, pred: Any, timeout: float = 120, tenant: str = "alpha") -> Any:
    end = time.time() + timeout
    while time.time() < end:
        doc = call("GET", path, tenant=tenant)
        if pred(doc):
            return doc
        time.sleep(0.3)
    sys.exit(f"timed out waiting on {path}")


def compose(*args: str) -> str:
    return subprocess.run(["docker", "compose", *args], check=True, capture_output=True, text=True).stdout


def title(text: str) -> None:
    print(f"\n=== {text}")


def normal() -> None:
    title("normal job run")
    job = call("POST", "/jobs", {"type": "echo", "payload": {"hello": "world"}})
    print("created", job["id"], job["status"])
    done = wait_for(f"/jobs/{job['id']}", lambda d: d["status"] == "succeeded")
    print(f"succeeded on {done['worker_id']} attempts={done['attempts']} result={done['result']}")


def kill() -> None:
    title("worker killed mid-job (SIGKILL)")
    job = call("POST", "/jobs", {"type": "sleep", "payload": {"seconds": 8}})
    running = wait_for(f"/jobs/{job['id']}", lambda d: d["status"] == "running")
    victim = running["worker_id"]
    print(f"running on {victim} (fence {running['fence']}); docker compose kill -s SIGKILL {victim}")
    compose("kill", "-s", "SIGKILL", victim)
    t0 = time.time()
    done = wait_for(f"/jobs/{job['id']}", lambda d: d["status"] == "succeeded")
    print(f"succeeded on {done['worker_id']} after {time.time() - t0:.0f}s: attempts={done['attempts']} "
          f"fence={done['fence']}; error from attempt 1: {done['errors'][0]['message']!r} ({done['errors'][0]['worker_id']})")
    compose("start", victim)


def zombie() -> None:
    title("zombie worker rejected by its fencing token")
    job = call("POST", "/jobs", {"type": "sleep", "payload": {"seconds": 15}})
    running = wait_for(f"/jobs/{job['id']}", lambda d: d["status"] == "running")
    frozen = running["worker_id"]
    print(f"running on {frozen} with token {running['fence']}; freezing it (docker compose pause {frozen})")
    compose("pause", frozen)
    taken = wait_for(f"/jobs/{job['id']}", lambda d: d["status"] == "running" and d["fence"] >= 2)
    print(f"lease expired; {taken['worker_id']} took over with token {taken['fence']}")
    done = wait_for(f"/jobs/{job['id']}", lambda d: d["status"] == "succeeded")
    print(f"{done['worker_id']} finished it (token {done['fence']}); waking {frozen} up")
    compose("unpause", frozen)
    time.sleep(4)
    logs = compose("logs", frozen, "--since", "90s")
    for line in logs.splitlines():
        if str(job["id"]) in line and ("lease" in line or "rejected" in line or "discarded" in line):
            print("  " + line.split("| ", 1)[-1])
    final = call("GET", f"/jobs/{job['id']}")
    print(f"stored: status={final['status']} worker={final['worker_id']} token={final['fence']} result={final['result']}")


def _started(tenant: str) -> int:
    counts = call("GET", "/stats", tenant=tenant)["counts"]
    return int(counts["running"] + counts["succeeded"])


def fair() -> None:
    title("fair sharing, weights alpha=1 beta=1 gamma=3")
    # /stats counts every job ever, so take a baseline and report only claims made during this run.
    baseline = {tenant: _started(tenant) for tenant in KEYS}
    leftover = {t: call("GET", "/stats", tenant=t)["counts"]["pending"] for t in KEYS}
    if any(leftover.values()):
        print(f"  note: pending jobs from earlier runs {leftover} will also be claimed and counted")
    for tenant in KEYS:
        call("POST", "/workflows", {"jobs": [{"key": f"j{i}", "type": "sleep", "payload": {"seconds": 0.3}}
                                             for i in range(150)]}, tenant=tenant)
    time.sleep(8)
    started = {tenant: _started(tenant) - baseline[tenant] for tenant in KEYS}
    total = sum(started.values()) or 1
    for tenant, n in started.items():
        print(f"  {tenant:6s} claimed {n:4d} this run  ({100 * n / total:.0f}%)")
    print("  (ideal 20 / 20 / 60; the remaining jobs keep draining in the background)")


def dlq() -> None:
    title("retries with backoff -> dead-letter queue -> replay")
    job = call("POST", "/jobs", {"type": "fail", "max_attempts": 3, "payload": {"message": "downstream is down"}})
    dead = wait_for(f"/jobs/{job['id']}", lambda d: d["status"] == "dead")
    for e in dead["errors"]:
        print(f"  attempt {e['attempt']} on {e['worker_id']} at {e['at']}: {e['message']}")
    in_dlq = [j["id"] for j in call("GET", "/dlq")["items"]]
    print("in /dlq:", job["id"] in in_dlq)
    first = call("POST", f"/dlq/{job['id']}/replay")
    second = call("POST", f"/dlq/{job['id']}/replay")
    print(f"replay -> status={first['status']} attempts={first['attempts']}; second replay -> {second.get('http_status')}")
    again = wait_for(f"/jobs/{job['id']}", lambda d: d["status"] == "dead" and d["fence"] >= 6)
    print(f"ran again and died again: fence={again['fence']} errors kept={len(again['errors'])}")


def workflow() -> None:
    title("workflow with a failed parent")
    jobs = [
        {"key": "extract", "type": "fail", "max_attempts": 1, "payload": {"message": "source missing"}},
        {"key": "transform", "type": "echo", "depends_on": ["extract"]},
        {"key": "load", "type": "echo", "depends_on": ["transform"]},
        {"key": "audit", "type": "echo", "depends_on": ["extract"], "on_parent_failure": "hold"},
        {"key": "notify", "type": "echo", "depends_on": ["extract"], "on_parent_failure": "continue"},
    ]
    loop = call("POST", "/workflows", {"jobs": [{"key": "a", "type": "echo", "depends_on": ["b"]},
                                                {"key": "b", "type": "echo", "depends_on": ["a"]}]})
    print(f"a loop is rejected: {loop['http_status']} {loop['error']['message']}")
    created = call("POST", "/workflows", {"jobs": jobs})["jobs"]
    ids = {k: v["id"] for k, v in created.items()}
    wait_for(f"/jobs/{ids['extract']}", lambda d: d["status"] == "dead")
    wait_for(f"/jobs/{ids['notify']}", lambda d: d["status"] == "succeeded")
    for key, jid in ids.items():
        d = call("GET", f"/jobs/{jid}")
        by = next((k for k, v in ids.items() if v == d["canceled_by"]), None)
        extra = f" canceled_by={by}" if by else ""
        print(f"  {key:9s} {d['status']:9s}{extra}")


SCENARIOS = {"normal": normal, "kill": kill, "zombie": zombie, "fair": fair, "dlq": dlq, "workflow": workflow}

if __name__ == "__main__":
    names = sys.argv[1:] or ["all"]
    for name in (list(SCENARIOS) if names == ["all"] else names):
        SCENARIOS[name]()
