"""Settings, all read from environment variables (see .env.example)."""

from __future__ import annotations

import socket
from functools import lru_cache

from pydantic import Field, model_validator
from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    model_config = SettingsConfigDict(extra="ignore")

    mongo_uri: str = "mongodb://mongo:27017/?replicaSet=rs0"
    mongo_db: str = "scheduler"
    mongo_server_selection_timeout_ms: int = 5000

    # Leases. Heartbeat defaults to a third of the lease.
    lease_seconds: float = Field(default=30.0, gt=0)
    heartbeat_seconds: float | None = Field(default=None, gt=0)

    # Retry backoff: delay before attempt N+1 = min(cap, base * 2^(N-1)) * U(jitter_min, 1).
    backoff_base_seconds: float = Field(default=2.0, ge=0)
    backoff_cap_seconds: float = Field(default=300.0, ge=0)
    backoff_jitter_min: float = Field(default=0.5, ge=0, le=1)

    max_request_bytes: int = Field(default=4 * 1024 * 1024, gt=0)

    # Worker loop.
    worker_id: str = Field(default_factory=socket.gethostname)
    idle_poll_min_seconds: float = Field(default=0.2, ge=0)
    idle_poll_max_seconds: float = Field(default=1.0, ge=0)
    worker_drain_seconds: float = Field(default=20.0, ge=0)
    cron_poll_seconds: float = Field(default=1.0, gt=0)

    # Demo tenants created by the seed step. Demo values only; override in .env.
    seed_key_alpha: str = "demo-alpha-key-change-me"
    seed_key_beta: str = "demo-beta-key-change-me"
    seed_key_gamma: str = "demo-gamma-key-change-me"
    seed_weight_alpha: int = Field(default=1, ge=1)
    seed_weight_beta: int = Field(default=1, ge=1)
    seed_weight_gamma: int = Field(default=3, ge=1)

    @model_validator(mode="after")
    def _defaults(self) -> Settings:
        if self.heartbeat_seconds is None:
            self.heartbeat_seconds = self.lease_seconds / 3
        if self.idle_poll_max_seconds < self.idle_poll_min_seconds:
            raise ValueError("IDLE_POLL_MAX_SECONDS must be >= IDLE_POLL_MIN_SECONDS")
        return self

    @property
    def heartbeat_interval(self) -> float:
        assert self.heartbeat_seconds is not None
        return self.heartbeat_seconds


@lru_cache
def get_settings() -> Settings:
    return Settings()
