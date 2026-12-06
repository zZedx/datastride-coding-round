"""Worker process entry point. M1: connects and idles; the claim loop lands in M3."""

from __future__ import annotations

import asyncio
import logging
import random
import signal

from scheduler.config import get_settings
from scheduler.db import ensure_indexes, make_client, wait_for_mongo

log = logging.getLogger("worker")


async def run() -> None:
    settings = get_settings()
    stop = asyncio.Event()
    loop = asyncio.get_running_loop()
    for sig in (signal.SIGTERM, signal.SIGINT):
        loop.add_signal_handler(sig, stop.set)

    client = make_client(settings)
    try:
        await wait_for_mongo(client)
        await ensure_indexes(client[settings.mongo_db])
        log.info("worker %s ready", settings.worker_id)
        while not stop.is_set():
            pause = random.uniform(settings.idle_poll_min_seconds, settings.idle_poll_max_seconds)
            try:
                await asyncio.wait_for(stop.wait(), timeout=pause)
            except TimeoutError:
                pass
        log.info("worker %s stopping", settings.worker_id)
    finally:
        await client.close()


def main() -> None:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s %(message)s")
    asyncio.run(run())


if __name__ == "__main__":
    main()
