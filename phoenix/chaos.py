"""The chaos verifier: break the system on purpose, then check that it held.

A chaos run:

1. starts a fresh system (ledger, coordinator, workers);
2. keeps submitting transfer workflows for the whole chaos window;
3. hard-kills processes on a schedule drawn from the seed: mostly workers,
   sometimes the coordinator, now and then the ledger. Workers also inject
   their own faults (dying right after an effect, stalling past a lease);
4. when the window ends, lets the system settle until every workflow has
   finished (liveness);
5. checks the invariants in `audit` (safety) and writes a JSON report.

The seed fixes the kill schedule and the workload, so a failing run can be
repeated with the same faults. It cannot fix the exact thread and network
timing of a real multi-process system, so two runs with one seed are alike,
not identical.
"""

import json
import os
import random
import time
from typing import Any, Dict, List, NamedTuple, Optional, Tuple

from phoenix import audit
from phoenix import httpkit
from phoenix import ledger_server
from phoenix import log
from phoenix import supervisor as supervisor_lib
from phoenix import workflows

# How often each kind of process is picked as a kill target.
KILL_WEIGHTS = (("worker", 0.70), ("coordinator", 0.20), ("ledger", 0.10))
REPORT_FILE = "chaos-report.json"


class Config:
    """Settings for one chaos run.

    Attributes:
        data_dir: Where databases and the report go. Wiped at start.
        duration: Seconds of active chaos.
        seed: Fixes the kill schedule, the workload and worker faults.
        kill_every: Average seconds between kills.
        rate: Workflows submitted per second during the window.
        workers: Number of worker processes.
        unsafe: "" for a safe ledger, or the guard to turn off: "dedup",
            "fencing" or "all".
        crash_after_effect: Per-step chance a worker dies after an effect.
        stall: Per-step chance a worker freezes past its lease.
        settle_timeout: Seconds allowed after the window for work to finish.
        verbose: Show every process's log lines.
    """

    def __init__(self, data_dir: str, duration: float = 30.0, seed: int = 1,
                 kill_every: float = 2.0, rate: float = 3.0, workers: int = 3,
                 unsafe: str = "", crash_after_effect: float = 0.05,
                 stall: float = 0.05, settle_timeout: float = 90.0,
                 verbose: bool = False) -> None:
        self.data_dir = data_dir
        self.duration = duration
        self.seed = seed
        self.kill_every = kill_every
        self.rate = rate
        self.workers = workers
        self.unsafe = unsafe
        self.crash_after_effect = crash_after_effect
        self.stall = stall
        self.settle_timeout = settle_timeout
        self.verbose = verbose


def kill_schedule(seed: int, duration: float, kill_every: float,
                  worker_names: List[str]) -> List[Tuple[float, str]]:
    """Plans every kill of a run, from the seed alone.

    Gaps between kills are drawn from 0.5x to 1.5x `kill_every`.

    Returns:
        (seconds after start, process name) pairs, in time order.
    """
    rng = random.Random(seed)
    kinds = [kind for kind, _ in KILL_WEIGHTS]
    weights = [weight for _, weight in KILL_WEIGHTS]
    schedule = []
    moment = 0.0
    while True:
        moment += rng.uniform(0.5, 1.5) * kill_every
        if moment >= duration:
            return schedule
        kind = rng.choices(kinds, weights)[0]
        target = rng.choice(worker_names) if kind == "worker" else kind
        schedule.append((round(moment, 2), target))


class Submitter:
    """Submits workflows without ever blocking the chaos loop.

    While the coordinator is dead, submissions wait in a queue. Blocking
    here instead would also stop the supervisor from restarting the
    coordinator, since both run in the same loop.
    """

    def __init__(self, coordinator_url: str) -> None:
        self.url = coordinator_url + "/workflows"
        self.pending: List[Dict[str, Any]] = []
        self.accepted = 0
        self.rejected: List[str] = []

    def add(self, items: List[Dict[str, Any]]) -> None:
        """Queues workflows; flush() sends them."""
        self.pending.extend(items)

    def flush(self) -> None:
        """Sends queued workflows until one fails to get through."""
        while self.pending:
            try:
                status, body = httpkit.call("POST", self.url, self.pending[0],
                                            timeout=2.0)
            except httpkit.Unreachable:
                return
            if status >= 500:
                return
            item = self.pending.pop(0)
            if status in (200, 201):
                self.accepted += 1
            else:
                self.rejected.append(f"{item.get('id')}: {status} {body}")


def run(config: Config) -> Dict[str, Any]:
    """Runs one chaos experiment and returns its report.

    The report is also written to `<data_dir>/chaos-report.json`.
    """
    supervisor_lib.reset_data_dir(config.data_dir)
    report_path = os.path.join(config.data_dir, REPORT_FILE)
    if os.path.exists(report_path):
        os.remove(report_path)
    system = supervisor_lib.Supervisor(supervisor_lib.Options(
        data_dir=config.data_dir, workers=config.workers,
        unsafe=config.unsafe, crash_after_effect=config.crash_after_effect,
        stall=config.stall, seed=config.seed, quiet=not config.verbose))
    try:
        system.start()
        workers = [n for n in system.names() if n.startswith("worker-")]
        schedule = kill_schedule(config.seed, config.duration,
                                 config.kill_every, workers)
        log.say("chaos", f"seed {config.seed}: {len(schedule)} kills planned "
                f"over {config.duration:g}s, ledger "
                f"{ledger_server.describe(config.unsafe)}")
        submitter = Submitter(system.coordinator_url)
        kills = _chaos_window(config, system, schedule, submitter)
        log.say("chaos", "window over; letting the system settle")
        settled_in = _settle(config, system, submitter)
        system.wait_for_zombies()
        report = build_report(
            config, Snapshot(
                state=_fetch(system, system.coordinator_url + "/state"),
                export=_fetch(system, system.coordinator_url + "/export"),
                ledger_audit=_fetch(system, system.ledger_url + "/audit")),
            schedule, kills, submitter, settled_in)
    finally:
        system.stop()
    with open(report_path, "w", encoding="utf-8") as fh:
        json.dump(report, fh, indent=2)
    report["report_path"] = report_path
    return report


def _chaos_window(config: Config, system: supervisor_lib.Supervisor,
                  schedule: List[Tuple[float, str]],
                  submitter: Submitter) -> Dict[str, int]:
    """Submits work and kills processes until the window closes."""
    kills: Dict[str, int] = {"worker": 0, "coordinator": 0, "ledger": 0}
    start = time.monotonic()
    next_kill = 0
    batch = 0
    while True:
        elapsed = time.monotonic() - start
        if elapsed >= config.duration:
            return kills
        # One batch per second, numbered so ids never repeat.
        while batch < int(elapsed) + 1:
            size = max(1, round(config.rate))
            submitter.add(workflows.sample_transfers(
                size, seed=config.seed * 100_000 + batch,
                start=batch * size + 1))
            batch += 1
        submitter.flush()
        while next_kill < len(schedule) and schedule[next_kill][0] <= elapsed:
            target = schedule[next_kill][1]
            next_kill += 1
            if system.kill(target):
                kind = "worker" if target.startswith("worker-") else target
                kills[kind] += 1
                log.say("chaos", f"t={elapsed:5.1f}s  kill -9 {target}")
        system.watch_once()
        time.sleep(0.05)


def _settle(config: Config, system: supervisor_lib.Supervisor,
            submitter: Submitter) -> Optional[float]:
    """Waits until every workflow has finished.

    Returns:
        Seconds it took, or None if the settle timeout ran out.
    """
    start = time.monotonic()
    last_report = 0.0
    while time.monotonic() - start < config.settle_timeout:
        system.watch_once()
        submitter.flush()
        try:
            _, state = httpkit.call("GET", system.coordinator_url + "/state",
                                    timeout=2.0)
        except httpkit.Unreachable:
            time.sleep(0.2)
            continue
        running = state["counts"]["RUNNING"]
        if running == 0 and not submitter.pending:
            return round(time.monotonic() - start, 1)
        if time.monotonic() - last_report > 3.0:
            log.say("chaos", f"settling: {running} workflows still running")
            last_report = time.monotonic()
        time.sleep(0.2)
    return None


def _fetch(system: supervisor_lib.Supervisor, url: str,
           timeout: float = 30.0) -> Any:
    """GETs a URL, retrying while a just-restarted service comes back.

    Keeps supervising meanwhile, so a service killed late in the run is
    restarted rather than waited on forever.
    """
    deadline = time.monotonic() + timeout
    while True:
        try:
            status, body = httpkit.call("GET", url, timeout=2.0)
            if status == 200:
                return body
        except httpkit.Unreachable:
            pass
        if time.monotonic() >= deadline:
            raise httpkit.Unreachable(f"{url} did not answer for "
                                      f"{timeout:.0f}s")
        system.watch_once()
        time.sleep(0.2)


class Snapshot(NamedTuple):
    """What the system answered at the end of a run."""
    state: Dict[str, Any]
    export: List[Dict[str, Any]]
    ledger_audit: Dict[str, Any]


def build_report(config: Config, snapshot: Snapshot,
                 schedule: List[Tuple[float, str]], kills: Dict[str, int],
                 submitter: Submitter,
                 settled_in: Optional[float]) -> Dict[str, Any]:
    """Judges a finished run and gathers everything worth reporting.

    Args:
        config: The run's settings.
        snapshot: The coordinator's and ledger's final answers.
        schedule: The planned kills, as (seconds, target).
        kills: How many of each kind of process were killed.
        submitter: The workload sender, for accepted and rejected counts.
        settled_in: Seconds it took to settle, or None if it never did.

    Returns:
        The report, ready to be saved as JSON.
    """
    state, export, ledger_audit = snapshot
    results = audit.check(state, ledger_audit, export,
                          expected_workflows=submitter.accepted)
    # A workload the coordinator refused was never tested, so it fails
    # the run instead of being silently dropped.
    results.append(audit.Result(
        "no submission rejected", not submitter.rejected,
        f"{len(submitter.rejected)} rejected" if submitter.rejected
        else "none rejected"))
    running = state["counts"]["RUNNING"]
    if settled_in is None:
        results = audit.skip_unquiet(results, running)
    events = state["event_totals"]
    return {
        "seed": config.seed,
        "duration": config.duration,
        "unsafe": config.unsafe,
        "faults": {"crash_after_effect": config.crash_after_effect,
                   "stall": config.stall},
        "kills": kills,
        "kill_schedule": schedule,
        "workflows_submitted": submitter.accepted,
        "workflows_rejected": submitter.rejected,
        "settle_timeout": config.settle_timeout,
        "settled_in_seconds": settled_in,
        "still_running": running,
        "leases_taken_over": events.get("lease_taken_over", 0),
        "stale_completions_rejected": events.get(
            "stale_completion_rejected", 0),
        "coordinator_recoveries": events.get("recovered", 0),
        "ledger_attempts": ledger_audit["attempts"],
        "stale_status_writes_fenced": ledger_audit["status_writes"]["stale"],
        "invariants": [r._asdict() for r in results],
        "verdict": verdict(results, settled_in is not None),
        "passed": all(r.ok for r in results) and settled_in is not None,
    }


PASS = "PASS"
FAIL = "FAIL"
UNSETTLED = "UNSETTLED"


def verdict(results: List[audit.Result], settled: bool) -> str:
    """PASS, FAIL (a safety check failed) or UNSETTLED (too slow).

    A run that ran out of settle time is not a safety failure by itself:
    it means work was still in flight, not that money was lost. It is
    FAIL only if a check that holds at every moment failed anyway.
    """
    if not all(r.ok for r in results):
        return FAIL
    return PASS if settled else UNSETTLED


_VERDICT_LINES = {
    PASS: "PASS",
    FAIL: "FAIL",
    UNSETTLED: ("UNSETTLED: no safety check failed, but work was still in "
                "flight when time ran out.\nThat is a liveness problem "
                "(too slow), not lost or doubled money. Try a longer "
                "--settle-timeout."),
}


def format_report(report: Dict[str, Any]) -> str:
    """Renders a report for the terminal."""
    kills = report["kills"]
    attempts = report["ledger_attempts"]
    settled = (f"settled in {report['settled_in_seconds']}s"
               if report["settled_in_seconds"] is not None
               else f"{report['still_running']} still running after the "
               f"{report['settle_timeout']:g}s settle timeout")
    lines = [
        "",
        f"chaos run, seed {report['seed']}, {report['duration']:g}s, ledger "
        f"{ledger_server.describe(report['unsafe'])}",
        f"  kills: {sum(kills.values())} (workers {kills['worker']}, "
        f"coordinator {kills['coordinator']}, ledger {kills['ledger']}); "
        f"coordinator recoveries: {report['coordinator_recoveries']}",
        f"  workflows: {report['workflows_submitted']} submitted, {settled}",
        f"  leases taken over: {report['leases_taken_over']}, stale "
        f"completions rejected: {report['stale_completions_rejected']}",
        f"  ledger: {attempts['applied']} applied, {attempts['deduped']} "
        f"duplicates caught, {attempts['stale']} zombie writes fenced off, "
        f"{report['stale_status_writes_fenced']} stale status writes fenced "
        "off",
        "",
        audit.format_table([audit.Result(**r) for r in report["invariants"]]),
        "",
        _VERDICT_LINES[report["verdict"]],
        f"report: {report['report_path']}",
    ]
    return "\n".join(lines)
