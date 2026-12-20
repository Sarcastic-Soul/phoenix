"""Command-line entry point: `python3 -m phoenix <command>`.

Commands:
  demo     start a fresh system, run transfer workflows, audit the result
  up       start the system and keep it running
  submit   send workflows from a JSON file to a running system
  status   show workflow progress
  kill     hard-kill one process (coordinator, ledger, worker-N, worker)
  audit    check the invariants against a running system
  chaos    kill processes at random for a while, then check that nothing broke

Exit codes: 0 success, 1 error, 2 bad usage, 3 an invariant failed,
4 no running system found, 5 chaos ran out of settle time (UNSETTLED).
"""

import argparse
import json
import os
import random
import signal
import sys
import time
from typing import Any, Dict, List, Optional

import phoenix
from phoenix.cli_args import DEFAULT_DATA_DIR
from phoenix.cli_args import DEMO_SPREAD_SECONDS
from phoenix.cli_args import build_parser

EXIT_ERROR = 1
EXIT_INVARIANT_FAILED = 3
EXIT_NOT_RUNNING = 4
EXIT_UNSETTLED = 5


class CliError(Exception):
    """An error to report to the user as one line, with an exit code."""

    def __init__(self, message: str, code: int = EXIT_ERROR) -> None:
        super().__init__(message)
        self.code = code


def _check_python_version() -> None:
    """Exits with a friendly message if Python is too old."""
    if sys.version_info < phoenix.MIN_PYTHON:
        wanted = ".".join(str(part) for part in phoenix.MIN_PYTHON)
        found = ".".join(str(part) for part in sys.version_info[:3])
        sys.stderr.write(
            f"PHOENIX needs Python {wanted} or newer, found {found}.\n")
        raise SystemExit(EXIT_ERROR)


# ----- helpers that talk to a running system -------------------------------

def _cluster(data_dir: str) -> Dict[str, Any]:
    # pylint: disable=import-outside-toplevel
    from phoenix import procutil
    from phoenix import supervisor
    not_running = CliError(
        f"no running PHOENIX found in {data_dir!r}. Start one with: "
        "python3 -m phoenix up", EXIT_NOT_RUNNING)
    try:
        cluster = supervisor.read_cluster(data_dir)
    except FileNotFoundError as err:
        raise not_running from err
    except (OSError, ValueError) as err:
        raise CliError(f"{data_dir}/cluster.json is unreadable ({err}); "
                       "restart the system with: python3 -m phoenix up",
                       EXIT_NOT_RUNNING) from err
    keys = ("supervisor_pid", "coordinator_url", "ledger_url", "pids")
    if (not isinstance(cluster, dict) or any(k not in cluster for k in keys)
            or not isinstance(cluster["supervisor_pid"], int)
            or not isinstance(cluster["pids"], dict)):
        raise CliError(f"{data_dir}/cluster.json is incomplete; restart "
                       "the system with: python3 -m phoenix up",
                       EXIT_NOT_RUNNING)
    # A supervisor killed with -9 leaves cluster.json behind. Its pids may
    # now belong to unrelated programs, so never act on them.
    if not procutil.pid_alive(cluster["supervisor_pid"]):
        raise not_running
    return cluster


def _get(url: str) -> Any:
    from phoenix import httpkit  # pylint: disable=import-outside-toplevel
    try:
        status, body = httpkit.call("GET", url, timeout=5.0)
    except httpkit.Unreachable as err:
        raise CliError(f"cannot reach {url} (is it restarting? try again "
                       "in a second)", EXIT_NOT_RUNNING) from err
    if status != 200:
        raise CliError(f"{url} answered {status}: {body}")
    return body


# A workflow file bigger than this is a mistake; refuse before reading it.
MAX_FILE_BYTES = 10 * 1024 * 1024


def _load_workflows(path: str, count: int) -> List[Dict[str, Any]]:
    from phoenix import httpkit  # pylint: disable=import-outside-toplevel
    try:
        if os.path.getsize(path) > MAX_FILE_BYTES:
            raise CliError(f"{path} is over {MAX_FILE_BYTES // 2**20} MB")
        with open(path, encoding="utf-8") as fh:
            loaded = httpkit.parse_json(fh.read())
    except FileNotFoundError as err:
        raise CliError(f"file not found: {path}") from err
    except IsADirectoryError as err:
        raise CliError(f"{path} is a folder, not a file") from err
    except (ValueError, UnicodeDecodeError) as err:
        raise CliError(f"{path} is not valid JSON: {err}") from err
    items = loaded if isinstance(loaded, list) else [loaded]
    if count == 1:
        return items
    copies = []
    for number in range(1, count + 1):
        for item in items:
            copy = dict(item) if isinstance(item, dict) else item
            if isinstance(copy, dict) and isinstance(copy.get("id"), str):
                copy["id"] = f"{copy['id']}-{number}"
            copies.append(copy)
    return copies


def _submit_all(coordinator_url: str,
                items: List[Any]) -> int:
    """Submits workflows, printing one line each. Returns failures."""
    from phoenix import httpkit  # pylint: disable=import-outside-toplevel
    failures = 0
    for item in items:
        size = len(json.dumps(item).encode())
        if size > httpkit.MAX_BODY_BYTES:
            # Checked here because the server closes the connection on a
            # body this big, which would look like an outage.
            failures += 1
            print(f"rejected: workflow is {size} bytes, limit is "
                  f"{httpkit.MAX_BODY_BYTES}")
            continue
        try:
            status, body = httpkit.call("POST", coordinator_url + "/workflows",
                                        item, timeout=5.0)
        except httpkit.Unreachable as err:
            raise CliError(f"coordinator unreachable: {err}",
                           EXIT_NOT_RUNNING) from err
        if status in (200, 201):
            verb = "submitted" if body["created"] else "already exists"
            print(f"{verb}: {body['id']}")
        else:
            failures += 1
            error = body.get("error") if isinstance(body, dict) else body
            print(f"rejected ({status}): {error}")
    return failures


def _audit(cluster: Dict[str, Any],
           expected_workflows: Optional[int] = None) -> bool:
    from phoenix import audit  # pylint: disable=import-outside-toplevel
    state = _get(cluster["coordinator_url"] + "/state")
    export = _get(cluster["coordinator_url"] + "/export")
    ledger_audit = _get(cluster["ledger_url"] + "/audit")
    results = audit.check(state, ledger_audit, export, expected_workflows)
    attempts = ledger_audit["attempts"]
    unsafe = _unsafe_mode(ledger_audit)
    from phoenix import ledger_server  # pylint: disable=import-outside-toplevel
    print(f"ledger ({ledger_server.describe(unsafe)}): "
          f"{attempts['applied']} applied, {attempts['deduped']} duplicates "
          f"caught, {attempts['stale']} zombie writes fenced off, "
          f"{ledger_audit['status_writes']['stale']} stale status writes "
          "fenced off")
    totals = state["event_totals"]
    print(f"coordinator: {totals.get('lease_taken_over', 0)} leases taken "
          f"over, {totals.get('stale_completion_rejected', 0)} stale "
          f"completions rejected")
    print(audit.format_table(results))
    passed = all(result.ok for result in results)
    print("PASS" if passed else "FAIL")
    return passed


def _unsafe_mode(ledger_audit: Dict[str, Any]) -> str:
    """Which guards a ledger had off: "", "dedup", "fencing" or "all"."""
    dedup, fencing = ledger_audit["dedup"], ledger_audit["fencing"]
    if dedup and fencing:
        return ""
    if not dedup and not fencing:
        return "all"
    return "dedup" if not dedup else "fencing"


# ----- commands -------------------------------------------------------------

def _stop_on_sigterm() -> None:
    """Treats SIGTERM like Ctrl-C, so the supervisor stops its children.

    Without this, `kill <supervisor pid>` would leave the coordinator, the
    ledger and the workers running with no parent.
    """
    def handler(_signum: int, _frame: Any) -> None:
        raise KeyboardInterrupt
    signal.signal(signal.SIGTERM, handler)


def _options(args: argparse.Namespace) -> Any:
    from phoenix import supervisor  # pylint: disable=import-outside-toplevel
    return supervisor.Options(
        data_dir=args.data_dir, workers=args.workers, unsafe=args.unsafe,
        crash_after_effect=args.crash_after_effect, stall=args.stall,
        seed=args.seed, crash_at=args.crash_at, stall_at=args.stall_at)


def cmd_up(args: argparse.Namespace) -> int:
    """Starts a system and keeps it running until Ctrl-C."""
    from phoenix import log  # pylint: disable=import-outside-toplevel
    from phoenix import supervisor  # pylint: disable=import-outside-toplevel
    _stop_on_sigterm()
    if args.fresh:
        supervisor.reset_data_dir(args.data_dir)
    system = supervisor.Supervisor(_options(args))
    try:
        system.start()
        log.say("supervisor", f"up. dashboard: {system.coordinator_url}/  "
                "(Ctrl-C to stop)")
        system.run_forever()
    finally:
        system.stop()
    return 0


def cmd_demo(args: argparse.Namespace) -> int:
    """Starts a fresh system, feeds it transfers and audits them."""
    from phoenix import log  # pylint: disable=import-outside-toplevel
    from phoenix import supervisor  # pylint: disable=import-outside-toplevel
    _stop_on_sigterm()
    supervisor.reset_data_dir(args.data_dir)
    system = supervisor.Supervisor(_options(args))
    try:
        system.start()
        log.say("supervisor", f"dashboard: {system.coordinator_url}/")
        from phoenix import workflows  # pylint: disable=import-outside-toplevel
        transfers = workflows.sample_transfers(args.workflows, args.seed)
        spread = args.over
        if spread is None:
            spread = 0.0 if args.exit else DEMO_SPREAD_SECONDS
        accepted = _feed(system, transfers, max(spread, 0.0), args.data_dir)
        cluster = supervisor.read_cluster(args.data_dir)
        _wait_until_finished(system, cluster)
        system.wait_for_zombies()
        passed = _audit(supervisor.read_cluster(args.data_dir), accepted)
        if args.exit:
            return 0 if passed else EXIT_INVARIANT_FAILED
        log.say("supervisor", "still running; Ctrl-C to stop")
        system.run_forever()
        return 0 if passed else EXIT_INVARIANT_FAILED
    finally:
        system.stop()


def _kill_hint(data_dir: str) -> str:
    """The command a judge should type in a second terminal."""
    data = "" if data_dir == DEFAULT_DATA_DIR else f" --data-dir {data_dir}"
    return f"python3 -m phoenix{data} kill coordinator"


def _feed(system: Any, transfers: List[Dict[str, Any]], spread: float,
          data_dir: str) -> int:
    """Submits transfers evenly over `spread` seconds; returns how many
    were accepted.

    Keeps supervising while it waits, and queues submissions while the
    coordinator is down, so killing anything mid-demo is fine.
    """
    # pylint: disable=import-outside-toplevel
    from phoenix import chaos
    from phoenix import log
    submitter = chaos.Submitter(system.coordinator_url)
    if spread > 0:
        log.say("demo", f"sending {len(transfers)} transfers over "
                f"{spread:g}s. While they flow, try in another terminal:")
        log.say("demo", f"    {_kill_hint(data_dir)}"
                "      (or: kill ledger, kill worker)")
    start = time.monotonic()
    sent = 0
    last_report = start
    while sent < len(transfers) or submitter.pending:
        elapsed = time.monotonic() - start
        due = (len(transfers) if spread <= 0 else
               min(len(transfers), int(elapsed / spread * len(transfers)) + 1))
        if due > sent:
            submitter.add(transfers[sent:due])
            sent = due
        submitter.flush()
        system.watch_once()
        if time.monotonic() - last_report >= 2.0:
            log.say("progress", f"{submitter.accepted}/{len(transfers)} "
                    "transfers sent"
                    + (f", {len(submitter.pending)} waiting for the "
                       "coordinator" if submitter.pending else ""))
            last_report = time.monotonic()
        time.sleep(0.05)
    for problem in submitter.rejected:
        log.say("demo", f"rejected: {problem}")
    log.say("demo", f"all {submitter.accepted} transfers sent; waiting for "
            "them to finish")
    return submitter.accepted


def _wait_until_finished(system: Any, cluster: Dict[str, Any],
                         timeout: float = 300.0) -> None:
    """Keeps supervising until no workflow is running, printing progress."""
    from phoenix import httpkit  # pylint: disable=import-outside-toplevel
    from phoenix import log  # pylint: disable=import-outside-toplevel
    deadline = time.monotonic() + timeout
    last_report = 0.0
    while time.monotonic() < deadline:
        system.watch_once()
        try:
            _, state = httpkit.call("GET", cluster["coordinator_url"] +
                                    "/state", timeout=2.0)
        except httpkit.Unreachable:
            time.sleep(0.2)
            continue
        counts = state["counts"]
        if time.monotonic() - last_report > 2.0:
            log.say("progress", f"{counts['COMPLETED']} completed, "
                    f"{counts['RUNNING']} running, {counts['FAILED']} failed")
            last_report = time.monotonic()
        if counts["RUNNING"] == 0:
            return
        time.sleep(0.2)
    raise CliError(f"workflows still running after {timeout:.0f}s")


def cmd_submit(args: argparse.Namespace) -> int:
    """Sends workflows from a JSON file to the running system."""
    cluster = _cluster(args.data_dir)
    items = _load_workflows(args.file, args.count)
    failures = _submit_all(cluster["coordinator_url"], items)
    return EXIT_ERROR if failures else 0


def cmd_status(args: argparse.Namespace) -> int:
    """Prints workflow counts and per-step attempts."""
    cluster = _cluster(args.data_dir)
    state = _get(cluster["coordinator_url"] + "/state")
    counts = state["counts"]
    print(f"workflows: {counts['COMPLETED']} completed, {counts['RUNNING']} "
          f"running, {counts['FAILED']} failed")
    for workflow in state["workflows"]:
        if workflow["status"] == "COMPLETED":
            continue
        steps = " ".join(
            f"{s['name']}:{s['status'].lower()}(try {s['attempts']})"
            for s in workflow["steps"])
        print(f"  {workflow['id']:<20} {workflow['status']:<9} {steps}")
    print(f"dashboard: {cluster.get('dashboard_url', '?')}")
    return 0


def cmd_kill(args: argparse.Namespace) -> int:
    """Hard-kills one process of the running system."""
    cluster = _cluster(args.data_dir)
    pids = cluster["pids"]
    target = args.target
    if target == "worker":
        workers = sorted(name for name in pids if name.startswith("worker-"))
        if not workers:
            raise CliError("this system has no workers")
        target = random.choice(workers)
    if target not in pids:
        raise CliError(f"unknown target {args.target!r}; choose from: "
                       f"worker, {', '.join(sorted(pids))}")
    # SIGKILL on Linux and macOS. Windows has no SIGKILL; there os.kill
    # calls TerminateProcess, which is just as abrupt.
    hard = getattr(signal, "SIGKILL", signal.SIGTERM)
    try:
        os.kill(pids[target], hard)
    except ProcessLookupError as err:
        raise CliError(f"{target} is already down; the supervisor is "
                       "restarting it. Try again in a second.") from err
    except OSError as err:
        raise CliError(f"could not kill {target} (pid {pids[target]}): "
                       f"{err}") from err
    print(f"killed {target} (pid {pids[target]}); the supervisor will "
          "restart it")
    return 0


def cmd_audit(args: argparse.Namespace) -> int:
    """Runs every invariant check against the running system."""
    passed = _audit(_cluster(args.data_dir))
    return 0 if passed else EXIT_INVARIANT_FAILED


def cmd_chaos(args: argparse.Namespace) -> int:
    """Runs a chaos experiment and prints its report."""
    from phoenix import chaos  # pylint: disable=import-outside-toplevel
    _stop_on_sigterm()
    seed = args.seed if args.seed is not None else random.randrange(10_000)
    report = chaos.run(chaos.Config(
        data_dir=args.data_dir, duration=args.duration, seed=seed,
        kill_every=args.kill_every, rate=args.rate, workers=args.workers,
        unsafe=args.unsafe, crash_after_effect=args.crash_after_effect,
        stall=args.stall, settle_timeout=args.settle_timeout,
        verbose=args.verbose))
    print(chaos.format_report(report))
    if report["verdict"] != chaos.PASS:
        print("repeat these faults with: python3 -m phoenix chaos "
              f"--seed {seed} --duration {args.duration:g} "
              f"--kill-every {args.kill_every:g} --rate {args.rate:g} "
              f"--workers {args.workers} "
              f"--crash-after-effect {args.crash_after_effect:g} "
              f"--stall {args.stall:g} "
              f"--settle-timeout {args.settle_timeout:g}"
              + (f" --unsafe {args.unsafe}" if args.unsafe else ""))
    return {chaos.PASS: 0, chaos.UNSETTLED: EXIT_UNSETTLED}.get(
        report["verdict"], EXIT_INVARIANT_FAILED)


def cmd_run(args: argparse.Namespace) -> int:
    """Runs one process of the system. Used by the supervisor only."""
    # Imported here so `--help` and `--version` stay fast and so each
    # process only loads what it needs.
    # pylint: disable=import-outside-toplevel
    import sqlite3
    from phoenix import httpkit
    from phoenix import procutil
    try:
        return _run_role(args, httpkit, procutil)
    except sqlite3.Error as err:
        # E.g. a damaged database file: one clear line, not a traceback.
        db = getattr(args, "db", None) or "the database"
        sys.stderr.write(f"phoenix {args.role}: cannot use {db}: {err}\n")
        return EXIT_ERROR


def _run_role(args: argparse.Namespace, httpkit: Any, procutil: Any) -> int:
    """The body of cmd_run, for one role."""
    # pylint: disable=import-outside-toplevel
    if args.parent_pid is not None:
        procutil.exit_when_parent_dies(args.parent_pid)
    token = os.environ.get(httpkit.TOKEN_ENV) or None
    if args.role == "coordinator":
        from phoenix import coordinator
        coordinator.serve(args.port, args.db, _dashboard_html(), token=token)
    elif args.role == "ledger":
        from phoenix import ledger_server
        ledger_server.serve(args.port, args.db, unsafe=args.unsafe,
                            token=token)
    else:
        from phoenix import worker
        crash_at = (worker.parse_crash_at(args.crash_at)
                    if args.crash_at else None)
        faults = worker.Faults(args.crash_after_effect, args.stall, args.seed,
                               crash_at, args.stall_at)
        try:
            worker.Worker(args.name, args.coordinator, args.ledger,
                          faults, token=token).run()
        except KeyboardInterrupt:
            pass
    return 0


def _dashboard_html() -> Optional[bytes]:
    path = os.path.join(os.path.dirname(__file__), "dashboard.html")
    if not os.path.exists(path):
        return None
    with open(path, "rb") as fh:
        return fh.read()


_COMMANDS = {
    "demo": cmd_demo, "up": cmd_up, "submit": cmd_submit,
    "status": cmd_status, "kill": cmd_kill, "audit": cmd_audit,
    "chaos": cmd_chaos,
    "_run": cmd_run,
}


def main(argv: Optional[List[str]] = None) -> int:
    """Runs the CLI and returns the exit code."""
    _check_python_version()
    parser = build_parser()
    args = parser.parse_args(argv)
    if args.command is None:
        parser.print_help()
        return 0
    from phoenix import httpkit  # pylint: disable=import-outside-toplevel
    try:
        return _COMMANDS[args.command](args)
    except CliError as err:
        sys.stderr.write(f"phoenix: {err}\n")
        return err.code
    except httpkit.Unreachable as err:
        sys.stderr.write(f"phoenix: lost contact with the system: {err}\n")
        return EXIT_NOT_RUNNING
    except OSError as err:
        # Includes the supervisor's StartupError and "port in use".
        sys.stderr.write(f"phoenix: {err}\n")
        return EXIT_ERROR
    except KeyboardInterrupt:
        return 130


if __name__ == "__main__":
    sys.exit(main())
