"""Operator command to requeue blocked outbox records for another bounded retry group."""

from __future__ import annotations

import argparse
from uuid import UUID

from atlas.persistence.db import make_engine, make_session_factory
from atlas.persistence.repository import requeue_blocked_outbox
from atlas.settings import Settings


def main() -> None:
    parser = argparse.ArgumentParser(description="Requeue blocked ATLAS outbox events.")
    parser.add_argument("event_id", nargs="?", type=UUID, help="requeue one event; default requeues all")
    args = parser.parse_args()
    engine = make_engine(Settings.from_env().database_url)
    try:
        with make_session_factory(engine)() as session:
            count = requeue_blocked_outbox(session, args.event_id)
        print(f"Requeued {count} blocked outbox event(s).")
    finally:
        engine.dispose()


if __name__ == "__main__":
    main()
