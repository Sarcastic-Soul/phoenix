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
4 no running system found.
"""

import argparse
import json
import math
import os
import random
import signal
import sys
import time
from typing import Any, Dict, List, Optional

import phoenix

DEFAULT_DATA_DIR = ".phoenix-data"
# `demo` sends its transfers over this many seconds, so a judge has time
# to kill a process while work is in flight.
DEMO_SPREAD_SECONDS = 20.0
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


def _probability(text: str) -> float:
    value = float(text)
    if not 0.0 <= value <= 1.0:
        raise argparse.ArgumentTypeError("must be between 0 and 1")
    return value


def _crash_at(text: str) -> str:
    from phoenix import worker  # pylint: disable=import-outside-toplevel
    try:
        worker.parse_crash_at(text)
    except ValueError as err:
        raise argparse.ArgumentTypeError(str(err)) from err
    return text


def _bounded_float(low: float, high: float) -> Any:
    """An argparse type for a finite float with low < value <= high."""
    def parse(text: str) -> float:
        value = float(text)
        if not math.isfinite(value) or not low < value <= high:
            raise argparse.ArgumentTypeError(
                f"must be a number above {low:g} and at most {high:g}")
        return value
    return parse


def _bounded_int(low: int, high: int) -> Any:
    """An argparse type for a whole number from low to high."""
    def parse(text: str) -> int:
        value = int(text)
        if not low <= value <= high:
            raise argparse.ArgumentTypeError(
                f"must be from {low} to {high}")
        return value
    return parse


def _step_name(text: str) -> str:
    from phoenix import workflows  # pylint: disable=import-outside-toplevel
    if text not in workflows.STEP_TYPES:
        raise argparse.ArgumentTypeError(
            f"unknown step; choose from {', '.join(workflows.STEP_TYPES)}")
    return text


def _add_unsafe(sub: argparse.ArgumentParser) -> None:
    sub.add_argument(
        "--unsafe", nargs="?", const="all", default="",
        choices=["dedup", "fencing", "all"], metavar="GUARD",
        help="turn OFF a ledger guard to watch the audit catch it: dedup, "
             "fencing, or all (the default when no GUARD is given)")


def build_parser() -> argparse.ArgumentParser:
    """Builds the argument parser for every command."""
    parser = argparse.ArgumentParser(
        prog="phoenix",
        description=("A durable workflow engine you can kill -9, plus a "
                     "chaos verifier that checks it."))
    parser.add_argument("--version", action="version",
                        version=f"phoenix {phoenix.__version__}")
    parser.add_argument("--data-dir", default=DEFAULT_DATA_DIR,
                        help="where databases live (default: %(default)s)")
    commands = parser.add_subparsers(dest="command", metavar="COMMAND")

    def add_system_options(sub: argparse.ArgumentParser) -> None:
        sub.add_argument("--workers", type=_bounded_int(1, 32), default=3)
        _add_unsafe(sub)
        sub.add_argument("--crash-after-effect", type=_probability,
                         default=0.0, metavar="P",
                         help="chance a worker dies right after an effect")
        sub.add_argument("--stall", type=_probability, default=0.0,
                         metavar="P",
                         help="chance a worker freezes past its lease")
        sub.add_argument("--seed", type=int, default=None)
        sub.add_argument("--crash-at", type=_crash_at, default=None,
                         metavar="STEP:WHEN",
                         help="every worker dies once at this point, e.g. "
                              "debit:after (WHEN is before or after)")
        sub.add_argument("--stall-at", type=_step_name, default=None,
                         metavar="STEP",
                         help="every worker freezes once on this step, "
                              "long enough to wake up as a zombie")

    demo = commands.add_parser("demo", help="run a full demo and audit it")
    add_system_options(demo)
    demo.add_argument("--workflows", type=_bounded_int(1, 10_000),
                      default=40)
    demo.add_argument("--over", type=_bounded_float(-1, 3600), default=None,
                      metavar="SECONDS",
                      help="spread the transfers over this long, so there "
                           f"is time to kill things (default "
                           f"{DEMO_SPREAD_SECONDS:g}; 0 with --exit)")
    demo.add_argument("--exit", action="store_true",
                      help="stop after the audit instead of staying up")

    up = commands.add_parser("up", help="start the system and keep it up")
    add_system_options(up)
    up.add_argument("--fresh", action="store_true",
                    help="delete previous databases first")

    submit = commands.add_parser("submit", help="submit workflows from JSON")
    submit.add_argument("file", help="a workflow object or a list of them")
    submit.add_argument("--count", type=_bounded_int(1, 100_000), default=1,
                        help="submit this many copies (ids get a suffix)")

    commands.add_parser("status", help="show workflow progress")

    kill = commands.add_parser("kill", help="hard-kill one process")
    kill.add_argument("target",
                      help="coordinator, ledger, worker-N, or worker (random)")

    commands.add_parser("audit", help="check invariants on a running system")

    chaos = commands.add_parser(
        "chaos", help="kill processes at random, then check every invariant")
    chaos.add_argument("--duration", type=_bounded_float(0, 3600),
                       default=30.0,
                       metavar="SECONDS", help="length of the chaos window")
    chaos.add_argument("--seed", type=int, default=None,
                       help="fixes kills, workload and faults "
                            "(default: random)")
    chaos.add_argument("--kill-every", type=_bounded_float(0.1, 3600),
                       default=2.0,
                       metavar="SECONDS", help="average gap between kills")
    chaos.add_argument("--rate", type=_bounded_float(0, 100), default=3.0,
                       help="workflows submitted per second")
    chaos.add_argument("--workers", type=_bounded_int(1, 32), default=3)
    _add_unsafe(chaos)
    chaos.add_argument("--crash-after-effect", type=_probability,
                       default=0.05, metavar="P")
    chaos.add_argument("--stall", type=_probability, default=0.05,
                       metavar="P")
    chaos.add_argument("--settle-timeout", type=_bounded_float(0, 3600),
                       default=90.0, metavar="SECONDS",
                       help="how long to wait for work to finish after the "
                            "window before judging the run")
    chaos.add_argument("--verbose", action="store_true",
                       help="show every process's log lines")

    # Internal: how the supervisor starts each process. Given no help text,
    # so argparse leaves it out of --help.
    run = commands.add_parser("_run")
    run.add_argument("role", choices=["coordinator", "ledger", "worker"])
    run.add_argument("--port", type=int)
    run.add_argument("--db")
    run.add_argument("--unsafe", default="",
                     choices=["", "dedup", "fencing", "all"])
    run.add_argument("--stall-at", type=_step_name, default=None)
    run.add_argument("--name")
    run.add_argument("--coordinator")
    run.add_argument("--ledger")
    run.add_argument("--crash-after-effect", type=_probability, default=0.0)
    run.add_argument("--stall", type=_probability, default=0.0)
    run.add_argument("--seed", type=int, default=None)
    run.add_argument("--crash-at", type=_crash_at, default=None)
    run.add_argument("--parent-pid", type=int, default=None)
    return parser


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
    cluster = _cluster(args.data_dir)
    items = _load_workflows(args.file, args.count)
    failures = _submit_all(cluster["coordinator_url"], items)
    return EXIT_ERROR if failures else 0


def cmd_status(args: argparse.Namespace) -> int:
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
    passed = _audit(_cluster(args.data_dir))
    return 0 if passed else EXIT_INVARIANT_FAILED


def cmd_chaos(args: argparse.Namespace) -> int:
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
