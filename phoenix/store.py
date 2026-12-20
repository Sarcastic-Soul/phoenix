"""Durable workflow state for the coordinator, kept in SQLite.

SQLite is the write-ahead log here: the database runs in WAL mode with
synchronous=FULL, and every state change is one short transaction. If the
coordinator is killed at any point, the database holds either the state
before a change or the state after it, never half of one.

The model is deliberately small:

* A workflow is an ordered list of named steps. Steps run one at a time, in
  order. `workflows.current_step` points at the next step to run.
* A worker takes a step by claiming a lease. Every lease gets a new fencing
  token from one counter that only ever goes up, so a newer lease always has
  a larger token than an older one.
* A completion is accepted only if it carries the step's current token. A
  worker whose lease was taken over (because it stalled or the coordinator
  thought it was dead) holds an old token, so its late completion is
  rejected as stale.

Every method takes `now` as an argument instead of reading the clock, so the
tests can drive time by hand.
"""

import contextlib
import json
import sqlite3
import threading
from typing import Any, Dict, Iterator, List, Optional

# Workflow states.
RUNNING = "RUNNING"
COMPLETED = "COMPLETED"
FAILED = "FAILED"

# Step states.
PENDING = "PENDING"
LEASED = "LEASED"
DONE = "DONE"

# Completion outcomes returned to workers.
ACCEPTED = "accepted"
STALE = "stale"

# A step whose handler raises this many times fails its workflow. Crashes do
# not count: a killed worker is the system's problem, not the step's.
MAX_HANDLER_FAILURES = 5

_SCHEMA = """
CREATE TABLE IF NOT EXISTS meta (
    key   TEXT PRIMARY KEY,
    value INTEGER NOT NULL
);
CREATE TABLE IF NOT EXISTS workflows (
    id           TEXT PRIMARY KEY,
    input        TEXT NOT NULL,
    step_names   TEXT NOT NULL,
    status       TEXT NOT NULL,
    current_step INTEGER NOT NULL DEFAULT 0,
    error        TEXT,
    created_at   REAL NOT NULL,
    finished_at  REAL
);
CREATE TABLE IF NOT EXISTS steps (
    workflow_id   TEXT NOT NULL REFERENCES workflows(id),
    idx           INTEGER NOT NULL,
    name          TEXT NOT NULL,
    status        TEXT NOT NULL,
    attempts      INTEGER NOT NULL DEFAULT 0,
    failures      INTEGER NOT NULL DEFAULT 0,
    fence         INTEGER NOT NULL DEFAULT 0,
    lease_owner   TEXT,
    lease_expires REAL,
    available_at  REAL NOT NULL DEFAULT 0,
    result        TEXT,
    last_error    TEXT,
    PRIMARY KEY (workflow_id, idx)
);
CREATE TABLE IF NOT EXISTS events (
    id          INTEGER PRIMARY KEY AUTOINCREMENT,
    at          REAL NOT NULL,
    kind        TEXT NOT NULL,
    workflow_id TEXT,
    idx         INTEGER,
    fence       INTEGER,
    detail      TEXT
);
CREATE INDEX IF NOT EXISTS workflows_by_status ON workflows(status, created_at);
INSERT OR IGNORE INTO meta (key, value) VALUES ('fence', 0);
"""


class ConflictError(Exception):
    """A workflow id was reused with different contents."""


class Store:
    """All coordinator state, behind one lock and one SQLite connection.

    One connection plus a lock keeps the concurrency story simple to explain:
    the HTTP server is threaded, but database changes happen one at a time.
    The work per request is tiny, so this is not a bottleneck at demo scale.
    """

    def __init__(self, path: str) -> None:
        """Opens (or creates) the database at `path`.

        Args:
            path: File path of the SQLite database, or ":memory:".
        """
        self._lock = threading.Lock()
        self._conn = sqlite3.connect(
            path, isolation_level=None, check_same_thread=False, timeout=10)
        self._conn.row_factory = sqlite3.Row
        self._conn.execute("PRAGMA journal_mode=WAL")
        # FULL, not NORMAL: an acknowledged commit must survive power loss,
        # not only a process kill.
        self._conn.execute("PRAGMA synchronous=FULL")
        self._conn.execute("PRAGMA foreign_keys=ON")
        self._conn.executescript(_SCHEMA)

    def close(self) -> None:
        """Closes the database connection."""
        with self._lock:
            self._conn.close()

    @contextlib.contextmanager
    def _tx(self) -> Iterator[sqlite3.Connection]:
        """Runs a block as one write transaction, under the store lock."""
        with self._lock:
            self._conn.execute("BEGIN IMMEDIATE")
            try:
                yield self._conn
                self._conn.execute("COMMIT")
            except BaseException:
                # Also covers a failed COMMIT (e.g. disk full). Without the
                # rollback the connection would stay inside a transaction
                # and every later BEGIN would fail.
                if self._conn.in_transaction:
                    self._conn.execute("ROLLBACK")
                raise

    @staticmethod
    def _event(conn: sqlite3.Connection, now: float, kind: str,
               workflow_id: Optional[str] = None, idx: Optional[int] = None,
               fence: Optional[int] = None, detail: str = "") -> None:
        conn.execute(
            "INSERT INTO events (at, kind, workflow_id, idx, fence, detail) "
            "VALUES (?, ?, ?, ?, ?, ?)",
            (now, kind, workflow_id, idx, fence, detail))

    def submit(self, workflow_id: str, step_names: List[str],
               workflow_input: Dict[str, Any], now: float) -> bool:
        """Creates a workflow. Submitting the same workflow twice is safe.

        Args:
            workflow_id: Caller-chosen id. Reusing it is how a client retries
                a submit without creating a duplicate workflow.
            step_names: Step names, in the order they run.
            workflow_input: JSON-serialisable input given to every step.
            now: Current time in seconds.

        Returns:
            True if the workflow was created, False if it already existed
            with the same contents.

        Raises:
            ConflictError: If the id exists with different steps or input.
        """
        input_json = json.dumps(workflow_input, sort_keys=True)
        names_json = json.dumps(step_names)
        with self._tx() as conn:
            row = conn.execute(
                "SELECT input, step_names FROM workflows WHERE id = ?",
                (workflow_id,)).fetchone()
            if row is not None:
                if (row["input"] == input_json
                        and row["step_names"] == names_json):
                    return False
                raise ConflictError(
                    f"workflow {workflow_id!r} already exists with different "
                    "steps or input")
            conn.execute(
                "INSERT INTO workflows (id, input, step_names, status, "
                "created_at) VALUES (?, ?, ?, ?, ?)",
                (workflow_id, input_json, names_json, RUNNING, now))
            conn.executemany(
                "INSERT INTO steps (workflow_id, idx, name, status) "
                "VALUES (?, ?, ?, ?)",
                [(workflow_id, idx, name, PENDING)
                 for idx, name in enumerate(step_names)])
            self._event(conn, now, "submitted", workflow_id)
            return True

    def claim(self, worker_id: str, lease_seconds: float,
              now: float) -> Optional[Dict[str, Any]]:
        """Leases the next runnable step to a worker.

        A step is runnable when it is its workflow's current step and it is
        either pending (and past any retry delay) or leased with an expired
        lease. Taking over an expired lease is how work held by a dead or
        stalled worker gets done.

        Args:
            worker_id: Name of the claiming worker, for the event log.
            lease_seconds: How long the lease lasts without a heartbeat.
            now: Current time in seconds.

        Returns:
            The task as a dict, or None if nothing is runnable.
        """
        with self._tx() as conn:
            row = conn.execute(
                "SELECT s.workflow_id, s.idx, s.name, s.status, "
                "       s.lease_owner, s.attempts, w.input "
                "FROM workflows w JOIN steps s "
                "  ON s.workflow_id = w.id AND s.idx = w.current_step "
                "WHERE w.status = ? AND ("
                "  (s.status = ? AND s.available_at <= ?) OR "
                "  (s.status = ? AND s.lease_expires <= ?)) "
                "ORDER BY w.created_at, w.id LIMIT 1",
                (RUNNING, PENDING, now, LEASED, now)).fetchone()
            if row is None:
                return None
            fence = self._next_fence(conn)
            conn.execute(
                "UPDATE steps SET status = ?, attempts = attempts + 1, "
                "fence = ?, lease_owner = ?, lease_expires = ? "
                "WHERE workflow_id = ? AND idx = ?",
                (LEASED, fence, worker_id, now + lease_seconds,
                 row["workflow_id"], row["idx"]))
            if row["status"] == LEASED:
                self._event(conn, now, "lease_taken_over", row["workflow_id"],
                            row["idx"], fence,
                            f"from {row['lease_owner']} to {worker_id}")
            self._event(conn, now, "leased", row["workflow_id"], row["idx"],
                        fence, worker_id)
            previous = conn.execute(
                "SELECT name, result FROM steps "
                "WHERE workflow_id = ? AND idx < ? ORDER BY idx",
                (row["workflow_id"], row["idx"])).fetchall()
            return {
                "workflow_id": row["workflow_id"],
                "idx": row["idx"],
                "step": row["name"],
                "fence": fence,
                "attempt": row["attempts"] + 1,
                "input": json.loads(row["input"]),
                "previous": {p["name"]: json.loads(p["result"])
                             for p in previous},
            }

    @staticmethod
    def _next_fence(conn: sqlite3.Connection) -> int:
        conn.execute("UPDATE meta SET value = value + 1 WHERE key = 'fence'")
        return conn.execute(
            "SELECT value FROM meta WHERE key = 'fence'").fetchone()[0]

    def heartbeat(self, workflow_id: str, idx: int, fence: int,
                  lease_seconds: float, now: float) -> bool:
        """Extends a lease, if the caller still holds it.

        Returns:
            True if the lease was extended. False means the lease was taken
            over; the worker should stop, since its completion will be
            rejected anyway.
        """
        with self._tx() as conn:
            cursor = conn.execute(
                "UPDATE steps SET lease_expires = ? "
                "WHERE workflow_id = ? AND idx = ? AND status = ? "
                "AND fence = ?",
                (now + lease_seconds, workflow_id, idx, LEASED, fence))
            return cursor.rowcount == 1

    def complete(self, workflow_id: str, idx: int, fence: int,
                 result: Any, now: float) -> str:
        """Records a finished step and moves its workflow forward.

        The fencing token is the only authority. A completion is accepted if
        its token is the step's current token, even if the lease timed out,
        because no newer lease exists. Sending the same accepted completion
        again (a worker retrying after a lost reply) is accepted again with
        no change. Token 0 means "never leased" and is always refused.

        Returns:
            ACCEPTED or STALE.
        """
        with self._tx() as conn:
            step = conn.execute(
                "SELECT status, fence FROM steps "
                "WHERE workflow_id = ? AND idx = ?",
                (workflow_id, idx)).fetchone()
            if step is None or fence < 1 or step["fence"] != fence:
                self._event(conn, now, "stale_completion_rejected",
                            workflow_id, idx, fence)
                return STALE
            if step["status"] == DONE:
                return ACCEPTED
            conn.execute(
                "UPDATE steps SET status = ?, result = ?, lease_owner = NULL, "
                "lease_expires = NULL WHERE workflow_id = ? AND idx = ?",
                (DONE, json.dumps(result), workflow_id, idx))
            step_count = conn.execute(
                "SELECT COUNT(*) FROM steps WHERE workflow_id = ?",
                (workflow_id,)).fetchone()[0]
            if idx + 1 >= step_count:
                conn.execute(
                    "UPDATE workflows SET status = ?, current_step = ?, "
                    "finished_at = ? WHERE id = ?",
                    (COMPLETED, idx + 1, now, workflow_id))
                self._event(conn, now, "workflow_completed", workflow_id)
            else:
                conn.execute(
                    "UPDATE workflows SET current_step = ? WHERE id = ?",
                    (idx + 1, workflow_id))
            self._event(conn, now, "step_done", workflow_id, idx, fence)
            return ACCEPTED

    def fail(self, workflow_id: str, idx: int, fence: int, error: str,
             retry_delay: float, now: float) -> str:
        """Records a step handler error and schedules a retry.

        After MAX_HANDLER_FAILURES errors the whole workflow is marked
        FAILED, so a step that can never succeed does not loop forever.
        Only a step that is still leased with this token can fail, so a
        worker repeating its report after a lost reply counts once.

        Returns:
            ACCEPTED or STALE.
        """
        with self._tx() as conn:
            step = conn.execute(
                "SELECT status, fence, failures FROM steps "
                "WHERE workflow_id = ? AND idx = ?",
                (workflow_id, idx)).fetchone()
            if (step is None or fence < 1 or step["fence"] != fence
                    or step["status"] != LEASED):
                return STALE
            failures = step["failures"] + 1
            conn.execute(
                "UPDATE steps SET status = ?, failures = ?, last_error = ?, "
                "available_at = ?, lease_owner = NULL, lease_expires = NULL "
                "WHERE workflow_id = ? AND idx = ?",
                (PENDING, failures, error, now + retry_delay,
                 workflow_id, idx))
            self._event(conn, now, "step_error", workflow_id, idx, fence,
                        error)
            if failures >= MAX_HANDLER_FAILURES:
                conn.execute(
                    "UPDATE workflows SET status = ?, error = ?, "
                    "finished_at = ? WHERE id = ?",
                    (FAILED, error, now, workflow_id))
                self._event(conn, now, "workflow_failed", workflow_id,
                            detail=error)
            return ACCEPTED

    def recover(self, now: float) -> Dict[str, int]:
        """Runs once at coordinator start-up, after a crash or a clean stop.

        Leases that already expired are put back to pending. Leases still in
        their time window are left alone: their worker may well be alive and
        about to report back, and if it is not, the lease simply expires.

        Returns:
            Counts of leases found in flight and leases requeued.
        """
        with self._tx() as conn:
            in_flight = conn.execute(
                "SELECT COUNT(*) FROM steps WHERE status = ?",
                (LEASED,)).fetchone()[0]
            requeued = conn.execute(
                "UPDATE steps SET status = ?, lease_owner = NULL, "
                "lease_expires = NULL WHERE status = ? AND lease_expires <= ?",
                (PENDING, LEASED, now)).rowcount
            self._event(conn, now, "recovered",
                        detail=f"in_flight={in_flight} requeued={requeued}")
            return {"in_flight": in_flight, "requeued": requeued}

    def counts(self) -> Dict[str, int]:
        """Returns the number of workflows in each state."""
        with self._lock:
            return self._counts()

    def _counts(self) -> Dict[str, int]:
        """counts() without the lock, for callers that already hold it."""
        rows = self._conn.execute(
            "SELECT status, COUNT(*) AS n FROM workflows GROUP BY status"
        ).fetchall()
        counts = {RUNNING: 0, COMPLETED: 0, FAILED: 0}
        counts.update({row["status"]: row["n"] for row in rows})
        return counts

    def snapshot(self, limit: int = 50) -> Dict[str, Any]:
        """Returns a read-only view of the system for status and dashboard.

        Args:
            limit: Maximum number of workflows and events to include.
        """
        with self._lock:
            workflows = self._conn.execute(
                "SELECT id, status, current_step, step_names, error "
                "FROM workflows ORDER BY created_at DESC, id LIMIT ?",
                (limit,)).fetchall()
            steps = self._conn.execute(
                "SELECT workflow_id, idx, name, status, attempts, fence, "
                "lease_owner FROM steps WHERE workflow_id IN ("
                "  SELECT id FROM workflows ORDER BY created_at DESC, id "
                "  LIMIT ?) ORDER BY workflow_id, idx", (limit,)).fetchall()
            events = self._conn.execute(
                "SELECT at, kind, workflow_id, idx, fence, detail FROM events "
                "ORDER BY id DESC LIMIT ?", (limit,)).fetchall()
            event_totals = self._conn.execute(
                "SELECT kind, COUNT(*) AS n FROM events GROUP BY kind"
            ).fetchall()
            done_steps = self._conn.execute(
                "SELECT COUNT(*) FROM steps WHERE status = ?", (DONE,)
            ).fetchone()[0]
            # Read under the same lock so counts and done_steps agree.
            counts = self._counts()
        steps_by_workflow: Dict[str, List[Dict[str, Any]]] = {}
        for step in steps:
            steps_by_workflow.setdefault(step["workflow_id"], []).append(
                {key: step[key] for key in
                 ("idx", "name", "status", "attempts", "fence",
                  "lease_owner")})
        return {
            "counts": counts,
            "done_steps": done_steps,
            "event_totals": {row["kind"]: row["n"] for row in event_totals},
            "workflows": [
                {"id": wf["id"], "status": wf["status"],
                 "current_step": wf["current_step"], "error": wf["error"],
                 "steps": steps_by_workflow.get(wf["id"], [])}
                for wf in workflows],
            "events": [dict(event) for event in events],
        }

    def export(self) -> List[Dict[str, Any]]:
        """Returns every workflow with its input and finished step indexes.

        The audit uses this to work out, independently of the ledger, what
        every account balance should be and which effects should exist.
        """
        with self._lock:
            workflows = self._conn.execute(
                "SELECT id, status, input FROM workflows ORDER BY id"
            ).fetchall()
            done = self._conn.execute(
                "SELECT workflow_id, idx, name FROM steps WHERE status = ? "
                "ORDER BY workflow_id, idx", (DONE,)).fetchall()
        done_by_workflow: Dict[str, List[Dict[str, Any]]] = {}
        for step in done:
            done_by_workflow.setdefault(step["workflow_id"], []).append(
                {"idx": step["idx"], "name": step["name"]})
        return [{"id": wf["id"], "status": wf["status"],
                 "input": json.loads(wf["input"]),
                 "done_steps": done_by_workflow.get(wf["id"], [])}
                for wf in workflows]
