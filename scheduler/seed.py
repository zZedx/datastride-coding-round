"""Create the demo tenants. Safe to run any number of times (upsert by fixed _id)."""

from __future__ import annotations

import asyncio
import logging
from dataclasses import dataclass

from scheduler.auth import hash_api_key
from scheduler.config import Settings, get_settings
from scheduler.db import Db, ensure_indexes, make_client, wait_for_mongo

log = logging.getLogger(__name__)


@dataclass(frozen=True)
class TenantSeed:
    id: str
    name: str
    weight: int
    api_key: str


def demo_tenants(settings: Settings) -> list[TenantSeed]:
    return [
        TenantSeed("tenant-alpha", "Alpha", settings.seed_weight_alpha, settings.seed_key_alpha),
        TenantSeed("tenant-beta", "Beta", settings.seed_weight_beta, settings.seed_key_beta),
        TenantSeed("tenant-gamma", "Gamma", settings.seed_weight_gamma, settings.seed_key_gamma),
    ]


async def seed_tenants(db: Db, tenants: list[TenantSeed]) -> None:
    for t in tenants:
        await db["tenants"].update_one(
            {"_id": t.id},
            [
                {
                    "$set": {
                        "name": t.name,
                        "weight": t.weight,
                        "api_key_hash": hash_api_key(t.api_key),
                        # Fair-queue position: kept across re-seeds, starts at 0.
                        "pass": {"$ifNull": ["$pass", 0]},
                        "created_at": {"$ifNull": ["$created_at", "$$NOW"]},
                        "updated_at": "$$NOW",
                    }
                }
            ],
            upsert=True,
        )
    await db["scheduler_state"].update_one(
        {"_id": "vtime"}, {"$setOnInsert": {"value": 0}}, upsert=True
    )


async def main() -> None:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s seed %(message)s")
    settings = get_settings()
    client = make_client(settings)
    try:
        await wait_for_mongo(client)
        db = client[settings.mongo_db]
        await ensure_indexes(db)
        tenants = demo_tenants(settings)
        await seed_tenants(db, tenants)
        log.info("seeded %d tenants: %s", len(tenants), ", ".join(t.id for t in tenants))
    finally:
        await client.close()


if __name__ == "__main__":
    asyncio.run(main())
