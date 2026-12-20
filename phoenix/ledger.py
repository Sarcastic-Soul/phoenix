"""The side-effect service: a tiny bank ledger with its own database.

Workflow steps move money here. It stands in for any outside system a real
workflow touches (payments, inventory, email), and it is where "did this
happen once?" is decided and later checked.

Every request carries an idempotency key (one per workflow step) and the
fencing token of the lease that sent it. In safe mode the ledger:

1. Rejects the request if a newer token has already been seen *by the
   ledger* for that key. This stops a zombie worker, one whose lease was
   taken over, from acting after the worker that replaced it reached the
   ledger. It cannot know about a newer lease that has not called yet: if
   the zombie arrives first, its call is the one applied, and the newer
   worker then gets the saved result from step 2. Either way the change
   happens once.
2. Returns the saved result if the key was already applied, without
   applying it again. This is what makes a retried step harmless, and it
   is what the "applied once" guarantee actually rests on. Fencing adds
   protection against late writes, which matters for changes that are not
   safe to replay; for these transfers, dedup alone would keep the money
   right.
3. Otherwise applies the change and saves the result, in one transaction.

Unsafe mode skips 1 and 2. It exists only so the chaos verifier can show it
catches the double-applies that the checks prevent.

Every attempt, whatever its outcome, goes into an attempt log for the audit.
"""

import contextlib
import json
import sqlite3
import threading
from typing import Any, Dict, Iterator, List, Optional, Tuple

APPLIED = "applied"
DEDUPED = "deduped"
STALE = "stale"

# Every account starts with this balance. Total money must never change.
DEFAULT_ACCOUNTS = {f"acct-{n:02d}": 1_000 for n in range(10)}

_SCHEMA = """
CREATE TABLE IF NOT EXISTS accounts (
    name    TEXT PRIMARY KEY,
    balance INTEGER NOT NULL
);
CREATE TABLE IF NOT EXISTS key_fences (
    idem_key  TEXT PRIMARY KEY,
    max_fence INTEGER NOT NULL
);
CREATE TABLE IF NOT EXISTS effects (
    id       INTEGER PRIMARY KEY AUTOINCREMENT,
    idem_key TEXT NOT NULL,
    fence    INTEGER NOT NULL,
    op       TEXT NOT NULL,
    result   TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS effects_by_key ON effects(idem_key);
CREATE TABLE IF NOT EXISTS notifications (
    id       INTEGER PRIMARY KEY AUTOINCREMENT,
    idem_key TEXT NOT NULL,
    message  TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS statuses (
    workflow_id TEXT PRIMARY KEY,
    idx         INTEGER NOT NULL,
    step        TEXT NOT NULL,
    fence       INTEGER NOT NULL
);
CREATE TABLE IF NOT EXISTS status_writes (
    id          INTEGER PRIMARY KEY AUTOINCREMENT,
    workflow_id TEXT NOT NULL,
    fence       INTEGER NOT NULL,
    outcome     TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS attempts (
    id       INTEGER PRIMARY KEY AUTOINCREMENT,
    idem_key TEXT NOT NULL,
    fence    INTEGER NOT NULL,
    outcome  TEXT NOT NULL
);
"""


class InvalidOperation(Exception):
    """The requested change is malformed (unknown type, bad amount...)."""


class Ledger:
    """Accounts, applied effects and the attempt log, in one SQLite file."""

    def __init__(self, path: str, safe: bool = True,
                 dedup: Optional[bool] = None,
                 fencing: Optional[bool] = None) -> None:
        """Opens the ledger and seeds accounts on first use.

        Args:
            path: SQLite file path, or ":memory:".
            safe: False turns off both checks (unless set one by one).
            dedup: Turns the idempotency-key check on or off.
            fencing: Turns the fencing-token checks on or off.
        """
        self.dedup = safe if dedup is None else dedup
        self.fencing = safe if fencing is None else fencing
        self.safe = self.dedup and self.fencing
        self._lock = threading.Lock()
        self._conn = sqlite3.connect(
            path, isolation_level=None, check_same_thread=False, timeout=10)
        self._conn.row_factory = sqlite3.Row
        self._conn.execute("PRAGMA journal_mode=WAL")
        self._conn.execute("PRAGMA synchronous=FULL")
        self._conn.executescript(_SCHEMA)
        with self._tx() as conn:
            conn.executemany(
                "INSERT OR IGNORE INTO accounts (name, balance) VALUES (?, ?)",
                DEFAULT_ACCOUNTS.items())

    def close(self) -> None:
        """Closes the database connection."""
        with self._lock:
            self._conn.close()

    @contextlib.contextmanager
    def _tx(self) -> Iterator[sqlite3.Connection]:
        with self._lock:
            self._conn.execute("BEGIN IMMEDIATE")
            try:
                yield self._conn
                self._conn.execute("COMMIT")
            except BaseException:
                # Also covers a failed COMMIT, which would otherwise leave
                # the connection stuck inside a transaction.
                if self._conn.in_transaction:
                    self._conn.execute("ROLLBACK")
                raise

    def apply(self, idem_key: str, fence: int,
              op: Dict[str, Any]) -> Tuple[str, Any]:
        """Applies one change, at most once per idempotency key (if safe).

        Args:
            idem_key: Unique per workflow step, e.g. "wf-7/1".
            fence: Fencing token of the lease that sent this request.
            op: The change, e.g. {"type": "debit", "account": "acct-01",
                "amount": 5}.

        Returns:
            (outcome, result). outcome is APPLIED, DEDUPED or STALE. result
            is the saved result for APPLIED and DEDUPED, None for STALE.

        Raises:
            InvalidOperation: If `op` is malformed. Nothing is recorded.
        """
        _validate_op(op)
        with self._tx() as conn:
            if self.fencing:
                row = conn.execute(
                    "SELECT max_fence FROM key_fences WHERE idem_key = ?",
                    (idem_key,)).fetchone()
                if row is not None and fence < row["max_fence"]:
                    self._log_attempt(conn, idem_key, fence, STALE)
                    return STALE, None
                conn.execute(
                    "INSERT INTO key_fences (idem_key, max_fence) "
                    "VALUES (?, ?) ON CONFLICT(idem_key) DO UPDATE "
                    "SET max_fence = MAX(max_fence, excluded.max_fence)",
                    (idem_key, fence))
            if self.dedup:
                done = conn.execute(
                    "SELECT result FROM effects WHERE idem_key = ? LIMIT 1",
                    (idem_key,)).fetchone()
                if done is not None:
                    self._log_attempt(conn, idem_key, fence, DEDUPED)
                    return DEDUPED, json.loads(done["result"])
            result = _execute(conn, idem_key, op)
            conn.execute(
                "INSERT INTO effects (idem_key, fence, op, result) "
                "VALUES (?, ?, ?, ?)",
                (idem_key, fence, json.dumps(op, sort_keys=True),
                 json.dumps(result)))
            self._log_attempt(conn, idem_key, fence, APPLIED)
            return APPLIED, result

    def set_status(self, workflow_id: str, fence: int, idx: int,
                   step: str) -> str:
        """Overwrites a workflow's public status: "step <idx> is done".

        This is a plain overwrite with no idempotency key, like most PUT
        APIs: writing the same status twice is harmless. What is not
        harmless is a frozen worker writing an OLD status after newer
        ones. Fencing tokens only go up, and each step is leased after the
        previous one finished, so a later step always carries a bigger
        token. With fencing on, a write with a token older than the one
        that wrote the current status is refused.

        Returns:
            APPLIED, or STALE if fencing refused it.
        """
        with self._tx() as conn:
            row = conn.execute(
                "SELECT fence FROM statuses WHERE workflow_id = ?",
                (workflow_id,)).fetchone()
            if self.fencing and row is not None and fence < row["fence"]:
                outcome = STALE
            else:
                conn.execute(
                    "INSERT INTO statuses (workflow_id, idx, step, fence) "
                    "VALUES (?, ?, ?, ?) ON CONFLICT(workflow_id) DO UPDATE "
                    "SET idx = excluded.idx, step = excluded.step, "
                    "fence = excluded.fence",
                    (workflow_id, idx, step, fence))
                outcome = APPLIED
            conn.execute(
                "INSERT INTO status_writes (workflow_id, fence, outcome) "
                "VALUES (?, ?, ?)", (workflow_id, fence, outcome))
            return outcome

    @staticmethod
    def _log_attempt(conn: sqlite3.Connection, idem_key: str, fence: int,
                     outcome: str) -> None:
        conn.execute(
            "INSERT INTO attempts (idem_key, fence, outcome) VALUES (?, ?, ?)",
            (idem_key, fence, outcome))

    def audit(self) -> Dict[str, Any]:
        """Summarises what the ledger holds, for the invariant checks.

        Returns:
            Totals, per-outcome attempt counts, and every idempotency key
            that was applied more than once (should always be empty in safe
            mode).
        """
        with self._lock:
            total = self._conn.execute(
                "SELECT COALESCE(SUM(balance), 0) FROM accounts").fetchone()[0]
            outcomes = self._conn.execute(
                "SELECT outcome, COUNT(*) AS n FROM attempts GROUP BY outcome"
            ).fetchall()
            duplicates = self._conn.execute(
                "SELECT idem_key, COUNT(*) AS n FROM effects "
                "GROUP BY idem_key HAVING n > 1 ORDER BY idem_key").fetchall()
            applied_keys = self._conn.execute(
                "SELECT COUNT(DISTINCT idem_key) FROM effects").fetchone()[0]
            notifications = self._conn.execute(
                "SELECT COUNT(*) FROM notifications").fetchone()[0]
            balances = self._conn.execute(
                "SELECT name, balance FROM accounts ORDER BY name").fetchall()
            keys = self._conn.execute(
                "SELECT DISTINCT idem_key FROM effects ORDER BY idem_key"
            ).fetchall()
            statuses = self._conn.execute(
                "SELECT workflow_id, idx FROM statuses").fetchall()
            status_outcomes = self._conn.execute(
                "SELECT outcome, COUNT(*) AS n FROM status_writes "
                "GROUP BY outcome").fetchall()
        attempt_counts = {APPLIED: 0, DEDUPED: 0, STALE: 0}
        attempt_counts.update({row["outcome"]: row["n"] for row in outcomes})
        status_counts = {APPLIED: 0, STALE: 0}
        status_counts.update(
            {row["outcome"]: row["n"] for row in status_outcomes})
        return {
            "safe": self.safe,
            "dedup": self.dedup,
            "fencing": self.fencing,
            "statuses": {row["workflow_id"]: row["idx"] for row in statuses},
            "status_writes": status_counts,
            "total_balance": total,
            "expected_total": sum(DEFAULT_ACCOUNTS.values()),
            "applied_keys": applied_keys,
            "applied_key_list": [row["idem_key"] for row in keys],
            "balances": {row["name"]: row["balance"] for row in balances},
            "starting_balances": dict(DEFAULT_ACCOUNTS),
            "notifications": notifications,
            "attempts": attempt_counts,
            "applied_more_than_once": [
                {"key": row["idem_key"], "times": row["n"]}
                for row in duplicates],
        }

    def applied_keys(self) -> List[str]:
        """Returns every idempotency key that has an applied effect."""
        with self._lock:
            rows = self._conn.execute(
                "SELECT DISTINCT idem_key FROM effects ORDER BY idem_key"
            ).fetchall()
        return [row["idem_key"] for row in rows]


def _validate_op(op: Any) -> None:
    if not isinstance(op, dict):
        raise InvalidOperation("op must be a JSON object")
    kind = op.get("type")
    if kind in ("debit", "credit"):
        account = op.get("account")
        amount = op.get("amount")
        if not isinstance(account, str) or account not in DEFAULT_ACCOUNTS:
            raise InvalidOperation(f"unknown account {account!r}")
        # bool is a subclass of int in Python; refuse it explicitly.
        if (not isinstance(amount, int) or isinstance(amount, bool)
                or not 0 < amount <= 1_000_000):
            raise InvalidOperation(
                "amount must be a whole number from 1 to 1000000")
    elif kind == "notify":
        message = op.get("message")
        if not isinstance(message, str) or not 0 < len(message) <= 500:
            raise InvalidOperation("message must be 1 to 500 characters")
    else:
        raise InvalidOperation(f"unknown op type {kind!r}")


def _execute(conn: sqlite3.Connection, idem_key: str,
             op: Dict[str, Any]) -> Dict[str, Any]:
    """Performs a validated change and returns its result."""
    kind = op["type"]
    if kind == "notify":
        cursor = conn.execute(
            "INSERT INTO notifications (idem_key, message) VALUES (?, ?)",
            (idem_key, op["message"]))
        return {"notification_id": cursor.lastrowid}
    # Overdrafts are allowed on purpose: the demo checks that money is
    # conserved, not that accounts stay positive.
    delta = -op["amount"] if kind == "debit" else op["amount"]
    conn.execute(
        "UPDATE accounts SET balance = balance + ? WHERE name = ?",
        (delta, op["account"]))
    balance = conn.execute(
        "SELECT balance FROM accounts WHERE name = ?",
        (op["account"],)).fetchone()[0]
    return {"account": op["account"], "balance": balance}
