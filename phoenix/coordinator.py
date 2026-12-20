"""The coordinator: an HTTP API in front of the durable store.

It holds no state of its own in memory. Everything lives in SQLite, so the
process can be killed at any moment and a fresh one picks up exactly where
the database says. On start-up it runs recovery once and logs what it found.
"""

import math
import os
import time
from typing import Any, Dict, Optional, Tuple

from phoenix import httpkit
from phoenix import log
from phoenix import store as store_lib
from phoenix import workflows

# A worker that stops heart-beating loses its step after this long.
LEASE_SECONDS = 3.0
# Overrides LEASE_SECONDS, e.g. a short lease to make tests faster.
LEASE_ENV = "PHOENIX_LEASE_SECONDS"
# Wait before retrying a step whose handler raised an error.
RETRY_DELAY_SECONDS = 0.5


def _field(body: Any, name: str, kind: type, minimum: int = 0) -> Any:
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
    # SQLite stores 64-bit integers; refuse anything that would overflow.
    if kind is int and not minimum <= value < 2**62:
        raise httpkit.HttpError(400, f"field {name!r} is out of range")
    if kind is str and not 0 < len(value) <= 200:
        raise httpkit.HttpError(
            400, f"field {name!r} must be 1-200 characters")
    return value


class Coordinator:
    """Request handlers for the coordinator API."""

    def __init__(self, store: store_lib.Store,
                 dashboard_html: Optional[bytes] = None,
                 lease_seconds: float = LEASE_SECONDS) -> None:
        self.store = store
        self.dashboard_html = dashboard_html
        self.lease_seconds = lease_seconds

    def routes(self) -> Dict[Tuple[str, str], httpkit.Handler]:
        """Returns the HTTP route table."""
        return {
            ("GET", "/health"): lambda _body: (200, {"role": "coordinator"}),
            ("GET", "/state"): lambda _body: (200, self.store.snapshot()),
            ("GET", "/export"): lambda _body: (200, self.store.export()),
            ("POST", "/workflows"): self.submit,
            ("POST", "/claim"): self.claim,
            ("POST", "/heartbeat"): self.heartbeat,
            ("POST", "/complete"): self.complete,
            ("POST", "/fail"): self.fail,
        }

    def submit(self, body: Any) -> Tuple[int, Any]:
        """POST /workflows: 201 if new, 200 if the same id was resent."""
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
        """POST /claim: leases the next runnable step, if there is one."""
        worker = _field(body, "worker", str)
        task = self.store.claim(worker, self.lease_seconds, time.time())
        return 200, {"task": task, "lease_seconds": self.lease_seconds}

    def heartbeat(self, body: Any) -> Tuple[int, Any]:
        """POST /heartbeat: extends a lease; held=False means it is lost."""
        held = self.store.heartbeat(
            _field(body, "workflow_id", str), _field(body, "idx", int),
            _field(body, "fence", int, 1), self.lease_seconds, time.time())
        return 200, {"held": held}

    def complete(self, body: Any) -> Tuple[int, Any]:
        """POST /complete: records a finished step, if the token is current."""
        if not isinstance(body, dict) or "result" not in body:
            raise httpkit.HttpError(400, "field 'result' is required")
        outcome = self.store.complete(
            _field(body, "workflow_id", str), _field(body, "idx", int),
            _field(body, "fence", int, 1), body["result"], time.time())
        return 200, {"outcome": outcome}

    def fail(self, body: Any) -> Tuple[int, Any]:
        """POST /fail: schedules a retry, or fails the workflow for good."""
        error = body.get("error") if isinstance(body, dict) else None
        if not isinstance(error, str):
            raise httpkit.HttpError(400, "field 'error' must be str")
        outcome = self.store.fail(
            _field(body, "workflow_id", str), _field(body, "idx", int),
            _field(body, "fence", int, 1), error[:500] or "unknown error",
            RETRY_DELAY_SECONDS, time.time())
        return 200, {"outcome": outcome}


def lease_from_env() -> float:
    """The lease length: PHOENIX_LEASE_SECONDS if set and sane, else 3 s."""
    try:
        value = float(os.environ.get(LEASE_ENV, LEASE_SECONDS))
    except ValueError:
        return LEASE_SECONDS
    if not math.isfinite(value) or not 0.2 <= value <= 60:
        return LEASE_SECONDS
    return value


# Routes only workers may call. They need this run's token.
WORKER_ROUTES = frozenset({"/claim", "/heartbeat", "/complete", "/fail"})


def serve(port: int, db_path: str, dashboard_html: Optional[bytes] = None,
          token: Optional[str] = None) -> None:
    """Runs the coordinator until the process is stopped.

    Args:
        port: TCP port on 127.0.0.1.
        db_path: SQLite file.
        dashboard_html: Page served at GET /, if any.
        token: If set, worker routes need it, so nothing but this run's
            workers can claim, heartbeat, complete or fail steps.
    """
    store = store_lib.Store(db_path)
    found = store.recover(time.time())
    coordinator = Coordinator(store, dashboard_html, lease_from_env())
    static = {}
    if dashboard_html is not None:
        static["/"] = ("text/html; charset=utf-8", dashboard_html)
    server = httpkit.JsonServer(port, coordinator.routes(), static,
                                token=token, protected=WORKER_ROUTES)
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
