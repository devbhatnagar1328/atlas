from __future__ import annotations

import os
import subprocess
import sys

import pytest
from sqlalchemy import create_engine, inspect, text


POSTGRES_URL = os.getenv("ATLAS_TEST_POSTGRES_URL")
pytestmark = [
    pytest.mark.integration,
    pytest.mark.skipif(not POSTGRES_URL, reason="set ATLAS_TEST_POSTGRES_URL to a disposable PostgreSQL database"),
]


def test_alembic_upgrade_creates_schema_and_seeds_service_graph():
    env = dict(os.environ)
    env["ATLAS_DATABASE_URL"] = POSTGRES_URL
    subprocess.run([sys.executable, "-m", "alembic", "upgrade", "head"], check=True, env=env)
    engine = create_engine(POSTGRES_URL)
    try:
        names = set(inspect(engine).get_table_names())
        assert {"services", "service_dependencies", "events", "outbox", "inbox", "alembic_version"} <= names
        with engine.connect() as connection:
            assert connection.scalar(text("SELECT count(*) FROM services")) == 7
            assert connection.scalar(text("SELECT count(*) FROM service_dependencies")) == 11
    finally:
        engine.dispose()
