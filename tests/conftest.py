from __future__ import annotations

import pytest
from fastapi.testclient import TestClient

from atlas.api.app import create_app
from atlas.metrics import api_metrics, worker_metrics
from atlas.persistence.db import make_engine, make_session_factory
from atlas.persistence.models import Base
from atlas.persistence.repository import seed_service_catalog
from atlas.settings import Settings


@pytest.fixture
def database():
    engine = make_engine("sqlite:///:memory:")
    Base.metadata.create_all(engine)
    sessions = make_session_factory(engine)
    with sessions() as session:
        seed_service_catalog(session)
    yield engine, sessions
    engine.dispose()


@pytest.fixture
def client(database):
    engine, sessions = database
    api_metrics.reset()
    app = create_app(
        Settings(database_url="sqlite:///:memory:", batch_max_events=100, request_max_bytes=1_048_576),
        engine=engine,
        session_factory=sessions,
    )
    with TestClient(app) as test_client:
        yield test_client


@pytest.fixture(autouse=True)
def reset_worker_metrics():
    worker_metrics.reset()
