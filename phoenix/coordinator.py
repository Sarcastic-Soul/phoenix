"""The coordinator: an HTTP API in front of the durable store.

It holds no state of its own in memory. Everything lives in SQLite, so the
process can be killed at any moment and a fresh one picks up exactly where
the database says. On start-up it runs recovery once and logs what it found.
"""

import time
from typing import Any, Dict, Optional, Tuple

from phoenix import httpkit
from phoenix import log
from phoenix import store as store_lib
from phoenix import workflows

# A worker that stops heart-beating loses its step after this long.
LEASE_SECONDS = 3.0
# Wait before retrying a step whose handler raised an error.
RETRY_DELAY_SECONDS = 0.5


def _field(body: Any, name: str, kind: type) -> Any:
    """Reads a required, typed field from a request body.

    Raises:
        httpkit.HttpError: 400 if the body or field is missing or mistyped.
    """
    if not isinstance(body, dict):
        raise httpkit.HttpError(400, "body must be a JSON object")
    value = body.get(name)
    # bool is a subclass of int, so a token of `true` must be refused.
    if not isinstance(value, kind) or (kind is int and isinstance(value, bool)):
        raise httpkit.HttpError(
            400, f"field {name!r} must be {kind.__name__}")
    return value


class Coordinator:
    """Request handlers for the coordinator API."""

    def __init__(self, store: store_lib.Store,
                 dashboard_html: Optional[bytes] = None) -> None:
        self.store = store
        self.dashboard_html = dashboard_html

    def routes(self) -> Dict[Tuple[str, str], httpkit.Handler]:
        """Returns the HTTP route table."""
        return {
            ("GET", "/health"): lambda _body: (200, {"role": "coordinator"}),
            ("GET", "/state"): lambda _body: (200, self.store.snapshot()),
            ("POST", "/workflows"): self.submit,
            ("POST", "/claim"): self.claim,
            ("POST", "/heartbeat"): self.heartbeat,
            ("POST", "/complete"): self.complete,
            ("POST", "/fail"): self.fail,
        }

    def submit(self, body: Any) -> Tuple[int, Any]:
        try:
            workflow_id, steps, data = workflows.validate(body)
            created = self.store.submit(workflow_id, steps, data, time.time())
        except workflows.InvalidWorkflow as err:
            raise httpkit.HttpError(400, str(err)) from err
        except store_lib.ConflictError as err:
            raise httpkit.HttpError(409, str(err)) from err
        return (201 if created else 200), {"id": workflow_id,
                                           "created": created}

    def claim(self, body: Any) -> Tuple[int, Any]:
        worker = _field(body, "worker", str)
        task = self.store.claim(worker, LEASE_SECONDS, time.time())
        return 200, {"task": task, "lease_seconds": LEASE_SECONDS}

    def heartbeat(self, body: Any) -> Tuple[int, Any]:
        held = self.store.heartbeat(
            _field(body, "workflow_id", str), _field(body, "idx", int),
            _field(body, "fence", int), LEASE_SECONDS, time.time())
        return 200, {"held": held}

    def complete(self, body: Any) -> Tuple[int, Any]:
        if not isinstance(body, dict) or "result" not in body:
            raise httpkit.HttpError(400, "field 'result' is required")
        outcome = self.store.complete(
            _field(body, "workflow_id", str), _field(body, "idx", int),
            _field(body, "fence", int), body["result"], time.time())
        return 200, {"outcome": outcome}

    def fail(self, body: Any) -> Tuple[int, Any]:
        outcome = self.store.fail(
            _field(body, "workflow_id", str), _field(body, "idx", int),
            _field(body, "fence", int), _field(body, "error", str)[:500],
            RETRY_DELAY_SECONDS, time.time())
        return 200, {"outcome": outcome}


def serve(port: int, db_path: str,
          dashboard_html: Optional[bytes] = None) -> None:
    """Runs the coordinator until the process is stopped."""
    store = store_lib.Store(db_path)
    found = store.recover(time.time())
    coordinator = Coordinator(store, dashboard_html)
    static = {}
    if dashboard_html is not None:
        static["/"] = ("text/html; charset=utf-8", dashboard_html)
    server = httpkit.JsonServer(port, coordinator.routes(), static)
    log.say("coordinator",
            f"listening on :{port}; recovery found {found['in_flight']} "
            f"leases in flight, requeued {found['requeued']} expired")
    try:
        server.serve_forever(poll_interval=0.2)
    except KeyboardInterrupt:
        pass
    finally:
        server.server_close()
        store.close()
