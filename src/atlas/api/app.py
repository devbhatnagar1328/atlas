"""FastAPI app factory. Production schema changes are applied by Alembic."""

from __future__ import annotations

from contextlib import asynccontextmanager
from fastapi import FastAPI, Request
from fastapi.exceptions import RequestValidationError
from fastapi.responses import JSONResponse
from sqlalchemy.orm import Session, sessionmaker

from atlas.api.middleware import RequestSizeAndLogMiddleware, configure_logging
from atlas.api.routes import router
from atlas.metrics import api_metrics
from atlas.persistence.db import make_engine, make_session_factory
from atlas.persistence.repository import EventConflictError, UnknownServiceError
from atlas.settings import Settings
from atlas.telemetry import configure_tracing, shutdown_tracing


def create_app(
    settings: Settings | None = None,
    *,
    engine=None,
    session_factory: sessionmaker[Session] | None = None,
) -> FastAPI:
    settings = settings or Settings.from_env()
    configure_tracing("atlas-api")
    owns_engine = engine is None and session_factory is None
    engine = engine or make_engine(settings.database_url)
    session_factory = session_factory or make_session_factory(engine)

    @asynccontextmanager
    async def lifespan(app: FastAPI):
        yield
        if owns_engine:
            app.state.engine.dispose()
        shutdown_tracing()

    configure_logging()
    app = FastAPI(
        title="ATLAS Event Ingestion",
        version="0.2.0",
        description="Durable local-first ingestion for validated ATLAS events.",
        lifespan=lifespan,
    )
    app.state.settings = settings
    app.state.engine = engine
    app.state.session_factory = session_factory
    app.add_middleware(RequestSizeAndLogMiddleware, max_bytes=settings.request_max_bytes)
    app.include_router(router)

    @app.exception_handler(RequestValidationError)
    async def request_validation_handler(request: Request, exc: RequestValidationError):
        api_metrics.increment("atlas_rejected_events_total")
        errors = exc.errors()
        detail = "; ".join(
            f"{'.'.join(str(part) for part in error['loc'])}: {error['msg']}"
            for error in errors[:5]
        )
        return JSONResponse(status_code=422, content={"detail": detail or "invalid request"})

    @app.exception_handler(EventConflictError)
    async def event_conflict_handler(request: Request, exc: EventConflictError):
        api_metrics.increment("atlas_rejected_events_total")
        return JSONResponse(status_code=409, content={"detail": str(exc)})

    @app.exception_handler(UnknownServiceError)
    async def unknown_service_handler(request: Request, exc: UnknownServiceError):
        api_metrics.increment("atlas_rejected_events_total")
        return JSONResponse(status_code=422, content={"detail": str(exc)})

    return app


app = create_app()


def run() -> None:
    import uvicorn

    uvicorn.run("atlas.api.app:app", host="127.0.0.1", port=8000, reload=False)
