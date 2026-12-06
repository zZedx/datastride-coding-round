"""Retry delay: before attempt N+1 wait min(cap, base * 2^(N-1)), scaled by a random factor in [jitter_min, 1].

The delay is computed inside the MongoDB update (with $rand) so a failure is recorded in one atomic write.
`backoff_bounds` is the same formula in Python, used by tests to check the stored delay.
"""

from __future__ import annotations

from typing import Any

from scheduler.config import Settings


def backoff_bounds(failed_attempt: int, settings: Settings) -> tuple[float, float]:
    full = min(settings.backoff_cap_seconds, settings.backoff_base_seconds * 2 ** (failed_attempt - 1))
    return full * settings.backoff_jitter_min, full


def backoff_ms_expr(settings: Settings, attempts: Any = "$attempts") -> dict[str, Any]:
    """Aggregation expression: delay in milliseconds after `attempts` failed tries."""
    base_ms = settings.backoff_base_seconds * 1000
    cap_ms = settings.backoff_cap_seconds * 1000
    jmin = settings.backoff_jitter_min
    return {
        "$multiply": [
            {"$min": [cap_ms, {"$multiply": [base_ms, {"$pow": [2, {"$subtract": [attempts, 1]}]}]}]},
            {"$add": [jmin, {"$multiply": [1 - jmin, {"$rand": {}}]}]},
        ]
    }
