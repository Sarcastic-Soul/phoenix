"""A worker process: claim a step, do it, report back, repeat.

For each step the worker:

1. claims a lease from the coordinator, getting a fencing token;
2. sends heartbeats in the background so the lease stays alive;
3. sends the step's change to the ledger with the step's idempotency key and
   its token;
4. reports completion to the coordinator with the same token.

A crash can happen between any two of these. That is fine by design: the
lease expires, another worker claims the step with a bigger token and does
it again, and the ledger's idempotency check turns the repeat into a no-op.

Faults can be injected on purpose for the chaos verifier:

* crash after effect: exit with no warning right after the ledger applied
  the change but before the coordinator heard about it. This is the window
  that causes double-applies in systems without idempotency.
* stall: freeze (heartbeats included) for longer than the lease, like a long
  GC pause, then carry on as if nothing happened. This creates a zombie whose
  token is out of date.
* crash at: exit at one exact point, "before" or "after" the effect of one
  named step, on that step's first attempt only. Used by the crash-point
  tests to check each failure window on its own, without luck involved.
"""

import os
import random
import threading
import time
from typing import Any, Callable, Dict, Optional, Tuple

from phoenix import httpkit
from phoenix import log
from phoenix import workflows

POLL_SECONDS = 0.2
# Simulated work per step, so a demo viewer can watch steps run and so kills
# often land mid-step.
WORK_SECONDS = 0.15
# Keep retrying a report this long before giving up on it. Giving up is
# safe: the lease expires and the step is redone, and the ledger dedups it.
REPORT_DEADLINE_SECONDS = 30.0
CRASH_EXIT_CODE = 137
# A --stall-at freeze lasts this many leases.
STALL_AT_LEASES = 4
# A 5xx this many times in a row is reported, not retried further.
MAX_SERVER_ERRORS = 3


class Faults:
    """Probabilities of injected faults, drawn from a seeded generator.

    Attributes:
        crash_after_effect: Chance per step of exiting right after the
            ledger applied the change.
        stall: Chance per step of freezing for longer than the lease.
        crash_at: Optional (step name, "before" or "after"): exit at that
            exact point on the step's first attempt.
        stall_at: Optional step name: freeze on that step's first attempt,
            before its effect, for STALL_AT_LEASES leases. Long enough for
            another worker to take the step over and finish the workflow,
            so the frozen one wakes up as a zombie every time.
    """

    def __init__(self, crash_after_effect: float = 0.0, stall: float = 0.0,
                 seed: Optional[int] = None,
                 crash_at: Optional[Tuple[str, str]] = None,
                 stall_at: Optional[str] = None) -> None:
        self.crash_after_effect = crash_after_effect
        self.stall = stall
        self.crash_at = crash_at
        self.stall_at = stall_at
        self._random = random.Random(seed)

    def roll(self, chance: float) -> bool:
        """Returns True with the given probability."""
        return chance > 0 and self._random.random() < chance

    def crash_point(self, task: Dict[str, Any], when: str) -> bool:
        """True if this task, at this moment, is the configured crash point."""
        return (self.crash_at == (task["step"], when)
                and task.get("attempt") == 1)

    def stall_for(self, task: Dict[str, Any], lease_seconds: float) -> float:
        """How long to freeze before this task's effect (0 for not at all)."""
        if self.stall_at == task["step"] and task.get("attempt") == 1:
            return lease_seconds * STALL_AT_LEASES
        if self.roll(self.stall):
            return lease_seconds * 2
        return 0.0


def parse_crash_at(text: str) -> Tuple[str, str]:
    """Parses "STEP:before" or "STEP:after".

    Raises:
        ValueError: If the text is not in that form.
    """
    step, _, when = text.partition(":")
    if not step or when not in ("before", "after"):
        raise ValueError("expected STEP:before or STEP:after, e.g. debit:after")
    return step, when


class _Heartbeat:
    """Keeps a lease alive from a background thread until stopped."""

    def __init__(self, beat: Callable[[], bool], interval: float) -> None:
        self._beat = beat
        self._interval = interval
        self._stop = threading.Event()
        self.paused = threading.Event()
        self._thread = threading.Thread(target=self._run, daemon=True)

    def __enter__(self) -> "_Heartbeat":
        self._thread.start()
        return self

    def __exit__(self, *exc_info: Any) -> None:
        self._stop.set()
        self._thread.join(timeout=2)

    def _run(self) -> None:
        while not self._stop.wait(self._interval):
            if self.paused.is_set():
                continue
            try:
                if not self._beat():
                    # The lease was taken over. Stop beating, but let the
                    # step carry on: the ledger and the coordinator check
                    # its fencing token and decide whether its work counts.
                    # That is what the stall fault exercises.
                    return
            except httpkit.Unreachable:
                pass  # Coordinator down; keep trying until it returns.


def _retry(action: Callable[[], Tuple[int, Any]], deadline: float,
           rng: random.Random) -> Optional[Tuple[int, Any]]:
    """Calls `action` until it gets an answer or the deadline passes.

    While the service is unreachable, keep trying until the deadline: it
    is probably restarting. A 5xx is retried a few times too, then
    returned, so a server bug that repeats ends in a reported failure
    rather than an endless loop. Backoff doubles from 50 ms up to 1 s,
    with jitter so that many workers reconnecting at once do not retry in
    lockstep.
    """
    delay = 0.05
    server_errors = 0
    while True:
        try:
            answer = action()
            if answer[0] < 500:
                return answer
            server_errors += 1
            if server_errors >= MAX_SERVER_ERRORS:
                return answer
        except httpkit.Unreachable:
            pass
        # Unreachable, or a 5xx: wait and try again.
        if time.monotonic() >= deadline:
            return None
        time.sleep(delay * (0.5 + rng.random()))
        delay = min(delay * 2, 1.0)


class Worker:
    """One worker process's main loop."""

    def __init__(self, name: str, coordinator_url: str, ledger_url: str,
                 faults: Optional[Faults] = None,
                 token: Optional[str] = None) -> None:
        self.name = name
        self.coordinator_url = coordinator_url
        self.ledger_url = ledger_url
        self.faults = faults or Faults()
        self.token = token
        self._rng = random.Random()
        self.stop = threading.Event()

    def _post(self, base: str, path: str,
              body: Dict[str, Any]) -> Tuple[int, Any]:
        return httpkit.call("POST", base + path, body, timeout=5.0,
                            token=self.token)

    def run(self) -> None:
        """Claims and runs steps until `stop` is set."""
        log.say(self.name, "ready")
        while not self.stop.is_set():
            try:
                status, body = self._post(self.coordinator_url, "/claim",
                                          {"worker": self.name})
            except httpkit.Unreachable:
                self.stop.wait(POLL_SECONDS * (1 + self._rng.random()))
                continue
            task = body.get("task") if status == 200 and body else None
            if task is None:
                self.stop.wait(POLL_SECONDS * (0.5 + self._rng.random()))
                continue
            self.run_task(task, float(body.get("lease_seconds", 3.0)))

    def run_task(self, task: Dict[str, Any], lease_seconds: float) -> None:
        """Runs one leased step from start to report."""
        ref = {"workflow_id": task["workflow_id"], "idx": task["idx"],
               "fence": task["fence"]}
        label = f"{task['workflow_id']}/{task['idx']} {task['step']}"

        def beat() -> bool:
            status, body = self._post(self.coordinator_url, "/heartbeat", ref)
            return status == 200 and bool(body and body.get("held"))

        with _Heartbeat(beat, lease_seconds / 3) as heartbeat:
            time.sleep(WORK_SECONDS)
            stall = self.faults.stall_for(task, lease_seconds)
            if stall:
                log.say(self.name, f"STALL injected on {label} "
                        f"(token {task['fence']}) for {stall:g}s")
                heartbeat.paused.set()
                time.sleep(stall)
                heartbeat.paused.clear()
            if self.faults.crash_point(task, "before"):
                log.say(self.name, f"CRASH at {label}, before its effect")
                os._exit(CRASH_EXIT_CODE)
            outcome, result = self._apply_effect(task)
            if outcome is None:
                return
            if outcome == "error":
                self._report("/fail", {**ref, "error": str(result)}, label)
                return
            if outcome == "stale":
                log.say(self.name, f"fenced off by ledger on {label} "
                        f"(token {task['fence']} is old); dropping it")
                return
            if not self._publish_status(task, label):
                return
            if (self.faults.crash_point(task, "after")
                    or self.faults.roll(self.faults.crash_after_effect)):
                log.say(self.name, f"CRASH injected after effect on {label}")
                os._exit(CRASH_EXIT_CODE)  # No cleanup: that is the point.
        self._report("/complete", {**ref, "result": result}, label)

    def _apply_effect(self, task: Dict[str, Any]) -> Tuple[Optional[str],
                                                           Any]:
        """Sends the step's change to the ledger.

        Returns:
            (outcome, result). outcome is "applied", "deduped", "stale",
            "error", or None if the ledger stayed unreachable.
        """
        try:
            op = workflows.build_op(task["step"], task["input"])
        except (workflows.InvalidWorkflow, KeyError) as err:
            return "error", f"cannot build step: {err}"
        body = {"key": workflows.idempotency_key(task["workflow_id"],
                                                 task["idx"]),
                "fence": task["fence"], "op": op}
        answer = _retry(lambda: self._post(self.ledger_url, "/apply", body),
                        time.monotonic() + REPORT_DEADLINE_SECONDS, self._rng)
        if answer is None:
            return None, None
        status, reply = answer
        if status != 200:
            message = reply.get("error") if isinstance(reply, dict) else reply
            return "error", f"ledger said {status}: {message}"
        return reply["outcome"], reply["result"]

    def _publish_status(self, task: Dict[str, Any], label: str) -> bool:
        """Sets the workflow's public status to "this step is done".

        Returns:
            True to go on and report the step; False to drop it (the
            ledger refused the write as stale, or could not be reached).
        """
        body = {"workflow_id": task["workflow_id"], "idx": task["idx"],
                "step": task["step"], "fence": task["fence"]}
        answer = _retry(lambda: self._post(self.ledger_url, "/status", body),
                        time.monotonic() + REPORT_DEADLINE_SECONDS, self._rng)
        if answer is None:
            return False
        status, reply = answer
        if status == 200 and reply.get("outcome") == "stale":
            log.say(self.name, f"status write for {label} fenced off "
                    f"(token {task['fence']} is old); dropping it")
            return False
        if status != 200:
            log.say(self.name, f"ledger said {status} to the status of "
                    f"{label}; leaving it for a retry")
            return False
        return True

    def _report(self, path: str, body: Dict[str, Any], label: str) -> None:
        answer = _retry(
            lambda: self._post(self.coordinator_url, path, body),
            time.monotonic() + REPORT_DEADLINE_SECONDS, self._rng)
        if answer is None:
            log.say(self.name, f"gave up reporting {label}; its lease will "
                    "expire and the step will be redone safely")
            return
        status, reply = answer
        outcome = reply.get("outcome") if isinstance(reply, dict) else None
        if outcome == "stale":
            log.say(self.name, f"completion for {label} rejected as stale "
                    f"(token {body['fence']})")
        elif status != 200:
            log.say(self.name, f"coordinator said {status} for {label}")
