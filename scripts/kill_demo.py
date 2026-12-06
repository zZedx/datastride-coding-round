"""Demo: submit a sleep job, SIGKILL the worker running it, watch it finish on another worker.

Usage (stack running):  python3 scripts/kill_demo.py
"""

from __future__ import annotations

import json
import subprocess
import sys
import time
import urllib.request

API = "http://localhost:8000"
KEY = "demo-alpha-key-change-me"


def call(method: str, path: str, body: dict | None = None) -> dict:
    data = json.dumps(body).encode() if body is not None else None
    req = urllib.request.Request(API + path, data=data, method=method,
                                 headers={"X-API-Key": KEY, "Content-Type": "application/json"})
    with urllib.request.urlopen(req) as r:
        return json.load(r)


def main() -> None:
    job = call("POST", "/jobs", {"type": "sleep", "payload": {"seconds": 8}})
    print("created", job["id"])
    while (j := call("GET", f"/jobs/{job['id']}"))["status"] != "running":
        time.sleep(0.2)
    victim = j["worker_id"]
    print(f"running on {victim} (fence {j['fence']}); killing it with SIGKILL")
    subprocess.run(["docker", "compose", "kill", "-s", "SIGKILL", victim], check=True, capture_output=True)
    t0 = time.time()
    while (j := call("GET", f"/jobs/{job['id']}"))["status"] != "succeeded":
        time.sleep(0.5)
        if time.time() - t0 > 120:
            sys.exit("job did not finish")
    print(f"succeeded on {j['worker_id']} attempts={j['attempts']} fence={j['fence']} "
          f"after {time.time() - t0:.1f}s; first error: {j['errors'][0]['message']!r} by {j['errors'][0]['worker_id']}")
    subprocess.run(["docker", "compose", "start", victim], check=True, capture_output=True)


if __name__ == "__main__":
    main()
