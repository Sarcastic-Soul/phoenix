"""HTTP front for the ledger, run as its own process.

It is a separate process on purpose: in a real system the side effect lives
in somebody else's service, and the engine can only reach it over the
network.
"""

from typing import Any, Dict, FrozenSet, Optional, Tuple

from phoenix import httpkit
from phoenix import ledger as ledger_lib
from phoenix import log

# Routes only this run's workers may call.
WORKER_ROUTES: FrozenSet[str] = frozenset({"/apply", "/status"})
# Values for --unsafe: which guards to turn off.
UNSAFE_MODES = ("dedup", "fencing", "all")


def _text(body: Any, name: str) -> str:
    value = body.get(name)
    if (not isinstance(value, str) or not 0 < len(value) <= 200
            or not value.isprintable()):
        raise httpkit.HttpError(
            400, f"{name} must be 1-200 printable characters")
    return value


def _whole(body: Any, name: str, low: int, high: int) -> int:
    value = body.get(name)
    if (not isinstance(value, int) or isinstance(value, bool)
            or not low <= value < high):
        raise httpkit.HttpError(
            400, f"{name} must be a whole number from {low} to {high - 1}")
    return value


def routes(ledger: ledger_lib.Ledger) -> Dict[Tuple[str, str],
                                                httpkit.Handler]:
    """Returns the HTTP route table for one ledger."""
    def apply(body: Any) -> Tuple[int, Any]:
        if not isinstance(body, dict):
            raise httpkit.HttpError(400, "body must be a JSON object")
        key = _text(body, "key")
        fence = _whole(body, "fence", 1, 2**62)
        try:
            outcome, result = ledger.apply(key, fence, body.get("op"))
        except ledger_lib.InvalidOperation as err:
            raise httpkit.HttpError(400, str(err)) from err
        return 200, {"outcome": outcome, "result": result}

    def status(body: Any) -> Tuple[int, Any]:
        if not isinstance(body, dict):
            raise httpkit.HttpError(400, "body must be a JSON object")
        outcome = ledger.set_status(
            _text(body, "workflow_id"), _whole(body, "fence", 1, 2**62),
            _whole(body, "idx", 0, 100), _text(body, "step"))
        return 200, {"outcome": outcome}

    return {
        ("GET", "/health"): lambda _body: (200, {"role": "ledger"}),
        ("GET", "/audit"): lambda _body: (200, ledger.audit()),
        ("POST", "/apply"): apply,
        ("POST", "/status"): status,
    }


def describe(unsafe: str) -> str:
    """A one-line description of which guards are on."""
    if not unsafe:
        return "safe"
    if unsafe == "all":
        return "UNSAFE (dedup and fencing are OFF)"
    return f"UNSAFE ({unsafe} is OFF)"


def serve(port: int, db_path: str, unsafe: str = "",
          token: Optional[str] = None) -> None:
    """Runs the ledger service until the process is stopped.

    Args:
        port: TCP port on 127.0.0.1.
        db_path: SQLite file.
        unsafe: "" for safe, or which guard to turn off: "dedup",
            "fencing" or "all".
        token: If set, the worker routes need it, so only this run's
            workers can change anything.
    """
    ledger = ledger_lib.Ledger(
        db_path, dedup=unsafe not in ("dedup", "all"),
        fencing=unsafe not in ("fencing", "all"))
    server = httpkit.JsonServer(port, routes(ledger), token=token,
                                protected=WORKER_ROUTES)
    log.say("ledger", f"listening on :{port}, mode {describe(unsafe)}")
    try:
        server.serve_forever(poll_interval=0.2)
    except KeyboardInterrupt:
        pass
    finally:
        server.server_close()
        ledger.close()
