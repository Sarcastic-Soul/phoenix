"""HTTP front for the ledger, run as its own process.

It is a separate process on purpose: in a real system the side effect lives
in somebody else's service, and the engine can only reach it over the
network.
"""

from typing import Any, Dict, Optional, Tuple

from phoenix import httpkit
from phoenix import ledger as ledger_lib
from phoenix import log


def routes(ledger: ledger_lib.Ledger) -> Dict[Tuple[str, str],
                                                httpkit.Handler]:
    def apply(body: Any) -> Tuple[int, Any]:
        if not isinstance(body, dict):
            raise httpkit.HttpError(400, "body must be a JSON object")
        key, fence, op = body.get("key"), body.get("fence"), body.get("op")
        if (not isinstance(key, str) or not 0 < len(key) <= 200
                or not key.isprintable()):
            raise httpkit.HttpError(
                400, "key must be 1-200 printable characters")
        if (not isinstance(fence, int) or isinstance(fence, bool)
                or not 1 <= fence < 2**62):
            raise httpkit.HttpError(
                400, "fence must be a whole number from 1 to 2**62")
        try:
            outcome, result = ledger.apply(key, fence, op)
        except ledger_lib.InvalidOperation as err:
            raise httpkit.HttpError(400, str(err)) from err
        return 200, {"outcome": outcome, "result": result}

    return {
        ("GET", "/health"): lambda _body: (200, {"role": "ledger"}),
        ("GET", "/audit"): lambda _body: (200, ledger.audit()),
        ("POST", "/apply"): apply,
    }


def serve(port: int, db_path: str, safe: bool,
          token: Optional[str] = None) -> None:
    """Runs the ledger service until the process is stopped.

    Args:
        port: TCP port on 127.0.0.1.
        db_path: SQLite file.
        safe: False turns off fencing and dedup.
        token: If set, POST /apply needs it, so only this run's workers can
            change balances.
    """
    ledger = ledger_lib.Ledger(db_path, safe=safe)
    mode = "safe" if safe else "UNSAFE (fencing and dedup are OFF)"
    server = httpkit.JsonServer(port, routes(ledger), token=token,
                                protected=frozenset({"/apply"}))
    log.say("ledger", f"listening on :{port}, mode {mode}")
    try:
        server.serve_forever(poll_interval=0.2)
    except KeyboardInterrupt:
        pass
    finally:
        server.server_close()
        ledger.close()
