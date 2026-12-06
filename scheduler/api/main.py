"""FastAPI app."""

from __future__ import annotations

import logging
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager

from fastapi import Depends, FastAPI, Request, Response
from starlette.middleware.base import RequestResponseEndpoint

from scheduler.api.jobs import router as jobs_router
from scheduler.api.schedules import router as schedules_router
from scheduler.auth import Tenant, get_db, get_tenant
from scheduler.config import Settings, get_settings
from scheduler.db import Db, ensure_indexes, make_client, ping, wait_for_mongo
from scheduler.errors import ApiError, error_response, install_error_handlers
from scheduler.models import ErrorOut, HealthOut, MeOut

log = logging.getLogger(__name__)


def create_app(settings: Settings | None = None) -> FastAPI:
    settings = settings or get_settings()

    @asynccontextmanager
    async def lifespan(app: FastAPI) -> AsyncIterator[None]:
        client = make_client(settings)
        await wait_for_mongo(client)
        app.state.db = client[settings.mongo_db]
        await ensure_indexes(app.state.db)
        try:
            yield
        finally:
            await client.close()

    app = FastAPI(
        title="Distributed Job Scheduler",
        lifespan=lifespan,
        responses={401: {"model": ErrorOut}, 422: {"model": ErrorOut}},
    )
    app.state.settings = settings
    install_error_handlers(app)

    @app.middleware("http")
    async def limit_body_size(request: Request, call_next: RequestResponseEndpoint) -> Response:
        # Cheap guard against huge bodies (checks the declared length; see the threat note).
        length = request.headers.get("content-length")
        if length is not None and length.isdigit() and int(length) > settings.max_request_bytes:
            return error_response(
                413, "payload_too_large", f"request body is over {settings.max_request_bytes} bytes"
            )
        return await call_next(request)

    app.include_router(jobs_router)
    app.include_router(schedules_router)

    @app.get("/health", response_model=HealthOut, responses={503: {"model": ErrorOut}})
    async def health(db: Db = Depends(get_db)) -> HealthOut:
        if not await ping(db):
            raise ApiError(503, "unavailable", "database unreachable")
        return HealthOut(status="ok", database="ok")

    @app.get("/me", response_model=MeOut)
    async def me(tenant: Tenant = Depends(get_tenant)) -> MeOut:
        return MeOut(tenant_id=tenant.id, name=tenant.name, weight=tenant.weight)

    return app


logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s api %(name)s %(message)s")
app = create_app()
