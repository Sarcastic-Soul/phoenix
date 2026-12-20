"""Command-line arguments for `python3 -m phoenix`.

Only parsing lives here; __main__ runs the commands.
"""

import argparse
import math
from typing import Any

import phoenix

DEFAULT_DATA_DIR = ".phoenix-data"
# `demo` sends its transfers over this many seconds, so a judge has time
# to kill a process while work is in flight.
DEMO_SPREAD_SECONDS = 20.0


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
    _add_system_commands(commands)
    _add_client_commands(commands)
    _add_chaos_command(commands)
    _add_run_command(commands)
    return parser


def _add_system_options(sub: argparse.ArgumentParser) -> None:
    """Options for commands that start a system: demo and up."""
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


def _add_system_commands(commands: Any) -> None:
    demo = commands.add_parser("demo", help="run a full demo and audit it")
    _add_system_options(demo)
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
    _add_system_options(up)
    up.add_argument("--fresh", action="store_true",
                    help="delete previous databases first")


def _add_client_commands(commands: Any) -> None:
    """Commands that talk to a system that is already running."""
    submit = commands.add_parser("submit", help="submit workflows from JSON")
    submit.add_argument("file", help="a workflow object or a list of them")
    submit.add_argument("--count", type=_bounded_int(1, 100_000), default=1,
                        help="submit this many copies (ids get a suffix)")

    commands.add_parser("status", help="show workflow progress")

    kill = commands.add_parser("kill", help="hard-kill one process")
    kill.add_argument("target",
                      help="coordinator, ledger, worker-N, or worker (random)")

    commands.add_parser("audit", help="check invariants on a running system")


def _add_chaos_command(commands: Any) -> None:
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


def _add_run_command(commands: Any) -> None:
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
