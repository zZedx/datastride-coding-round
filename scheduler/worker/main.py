"""Worker process entry point: `python -m scheduler.worker`."""

from __future__ import annotations

import asyncio
import logging
import signal

from scheduler.config import get_settings
from scheduler.db import ensure_indexes, make_client, wait_for_mongo
from scheduler.worker.runner import Worker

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
        db = client[settings.mongo_db]
        await ensure_indexes(db)
        log.info("worker %s ready (lease=%ss heartbeat=%ss)", settings.worker_id,
                 settings.lease_seconds, settings.heartbeat_interval)
        await Worker(db, settings).run(stop)
        log.info("worker %s stopped", settings.worker_id)
    finally:
        await client.close()


def main() -> None:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s %(message)s")
    asyncio.run(run())


if __name__ == "__main__":
    main()
