"""Run one Kafka consumer and one outbox relay on a local worker process."""

from __future__ import annotations

import logging
import threading
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from threading import Lock

from atlas.api.middleware import configure_logging
from atlas.messaging.consumer import EventConsumer
from atlas.messaging.kafka_client import KafkaPublisher, create_event_consumer
from atlas.messaging.outbox import OutboxRelay
from atlas.metrics import worker_metrics
from atlas.persistence.db import make_engine, make_session_factory
from atlas.persistence.repository import ping_database
from atlas.settings import Settings
from atlas.detection import process_telemetry
from atlas.telemetry import configure_tracing, shutdown_tracing

_worker_status = {"ready": False, "consumer": False}
_status_lock = Lock()


class _MetricsHandler(BaseHTTPRequestHandler):
    def do_GET(self) -> None:
        if self.path in {"/health/live", "/health/ready"}:
            with _status_lock:
                ready = bool(_worker_status["ready"])
            status = 200 if self.path.endswith("/live") or ready else 503
            body = (b'{"status":"alive"}' if self.path.endswith("/live") else
                (b'{"status":"ready"}' if ready else b'{"status":"starting_or_degraded"}'))
            self.send_response(status)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)
            return
        if self.path != "/metrics":
            self.send_error(404)
            return
        body = worker_metrics.render().encode("utf-8")
        self.send_response(200)
        self.send_header("Content-Type", "text/plain; version=0.0.4")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def log_message(self, _format: str, *_args) -> None:
        return


def main() -> None:
    configure_logging()
    configure_tracing("atlas-worker")
    settings = Settings.from_env()
    engine = make_engine(settings.database_url)
    sessions = make_session_factory(engine)
    publisher = KafkaPublisher(settings)
    metrics_server = ThreadingHTTPServer(
        ("127.0.0.1", settings.worker_metrics_port), _MetricsHandler
    )
    metrics_thread = threading.Thread(
        target=metrics_server.serve_forever, name="atlas-worker-metrics", daemon=True
    )
    metrics_thread.start()
    stop_event = threading.Event()
    relay = OutboxRelay(sessions, publisher, settings)
    relay_thread = threading.Thread(
        target=relay.run, args=(stop_event,), name="atlas-outbox-relay", daemon=True
    )
    relay_thread.start()
    try:
        with sessions() as session:
            ping_database(session)
        consumer = create_event_consumer(settings)
        with _status_lock:
            _worker_status["ready"] = True
            _worker_status["consumer"] = True
        processor = EventConsumer(sessions, publisher, settings, on_new_delivery=process_telemetry)
        logging.getLogger("atlas.worker").info("worker_started")
        processor.run(consumer)
    except KeyboardInterrupt:
        logging.getLogger("atlas.worker").info("worker_shutdown_requested")
    except Exception as exc:
        logging.getLogger("atlas.worker").error("worker_failed",
            extra={"error_type": type(exc).__name__})
        raise SystemExit("worker dependency or processing failure; inspect bounded logs and retry") from None
    finally:
        with _status_lock:
            _worker_status["ready"] = False
            _worker_status["consumer"] = False
        stop_event.set()
        relay_thread.join(timeout=12)
        metrics_server.shutdown()
        metrics_server.server_close()
        metrics_thread.join(timeout=2)
        publisher.close()
        engine.dispose()
        shutdown_tracing()


if __name__ == "__main__":
    main()
