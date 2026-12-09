"""Database engine and session construction."""

from __future__ import annotations

from sqlalchemy import Engine, create_engine
from sqlalchemy import event as sqlalchemy_event
from sqlalchemy.orm import Session, sessionmaker


def make_engine(database_url: str, *, echo: bool = False, **kwargs) -> Engine:
    options = {"pool_pre_ping": True, "echo": echo, **kwargs}
    if not database_url.startswith("sqlite"):
        options.setdefault("pool_size", 3)
        options.setdefault("max_overflow", 1)
        options.setdefault("pool_timeout", 10)
    elif ":memory:" in database_url:
        from sqlalchemy.pool import StaticPool

        options.setdefault("connect_args", {"check_same_thread": False})
        options.setdefault("poolclass", StaticPool)
    engine = create_engine(database_url, **options)
    if database_url.startswith("sqlite"):
        @sqlalchemy_event.listens_for(engine, "connect")
        def enable_sqlite_foreign_keys(connection, _record) -> None:
            # Let SQLAlchemy control BEGIN so nested savepoints participate in
            # the outer transaction under sqlite3's legacy transaction mode.
            connection.isolation_level = None
            cursor = connection.cursor()
            cursor.execute("PRAGMA foreign_keys=ON")
            cursor.close()

        @sqlalchemy_event.listens_for(engine, "begin")
        def begin_sqlite_transaction(connection) -> None:
            connection.exec_driver_sql("BEGIN")
    return engine


def make_session_factory(engine: Engine) -> sessionmaker[Session]:
    return sessionmaker(bind=engine, autoflush=False, expire_on_commit=False)
