"""Built-in job handlers. A handler is `async def (payload) -> result` and may run more than once."""

from __future__ import annotations

import asyncio
import random
from collections.abc import Awaitable, Callable
from typing import Any


class PermanentError(Exception):
    """Raise from a handler to skip retries and send the job straight to the dead-letter queue."""


Handler = Callable[[Any], Awaitable[Any]]


def _opts(payload: Any) -> dict[str, Any]:
    return payload if isinstance(payload, dict) else {}


async def echo(payload: Any) -> Any:
    return payload


async def sleep(payload: Any) -> Any:
    seconds = float(_opts(payload).get("seconds", 1))
    await asyncio.sleep(seconds)
    return {"slept": seconds}


async def fail(payload: Any) -> Any:
    opts = _opts(payload)
    message = str(opts.get("message", "fail handler always fails"))
    if opts.get("permanent"):
        raise PermanentError(message)
    raise RuntimeError(message)


async def flaky(payload: Any) -> Any:
    rate = float(_opts(payload).get("failure_rate", 0.5))
    if random.random() < rate:
        raise RuntimeError(f"flaky handler failed (failure_rate={rate})")
    return {"ok": True}


HANDLERS: dict[str, Handler] = {"echo": echo, "sleep": sleep, "fail": fail, "flaky": flaky}
