"""Helpers shared by the tests that run PHOENIX as real processes."""

import concurrent.futures
import json
import os
import subprocess
import sys
import tempfile
from typing import Any, Callable, Dict, NamedTuple, Optional, Sequence

PROJECT_ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
EXIT_INVARIANT_FAILED = 3
EXIT_NOT_RUNNING = 4
EXIT_UNSETTLED = 5
# A 1-second lease instead of 3 makes every crash cost a third as long.
FAST_LEASE = "1.0"


def env() -> Dict[str, str]:
    """The environment for a PHOENIX subprocess started by a test."""
    return dict(os.environ, PYTHONPATH=PROJECT_ROOT,
                PHOENIX_LEASE_SECONDS=FAST_LEASE)


class Run(NamedTuple):
    """The outcome of one `python -m phoenix` run."""
    returncode: int
    stdout: str
    stderr: str
    chaos_report: Optional[Dict[str, Any]]

    @property
    def output(self) -> str:
        """stdout and stderr together, for assertion messages."""
        return self.stdout + self.stderr


def run_phoenix(*args: str, timeout: float = 240) -> Run:
    """Runs `python -m phoenix --data-dir <fresh tmp> ARGS` to completion."""
    with tempfile.TemporaryDirectory() as data_dir:
        result = subprocess.run(
            [sys.executable, "-m", "phoenix", "--data-dir", data_dir, *args],
            capture_output=True, text=True, env=env(), timeout=timeout,
            check=False)
        report = None
        report_path = os.path.join(data_dir, "chaos-report.json")
        if os.path.exists(report_path):
            with open(report_path, encoding="utf-8") as fh:
                report = json.load(fh)
    return Run(result.returncode, result.stdout, result.stderr, report)


def run_parallel(cases: Dict[str, Sequence[str]],
                 runner: Optional[Callable[..., Run]] = None
                 ) -> Dict[str, Run]:
    """Runs one phoenix command per case, all at once.

    Real-process tests spend most of their time waiting on leases and
    restarts, not on the CPU, so running them side by side saves minutes.

    Args:
        cases: Name -> command-line arguments.
        runner: Called with each case's arguments; run_phoenix by default.

    Returns:
        Name -> finished run.
    """
    runner = runner or run_phoenix
    with concurrent.futures.ThreadPoolExecutor(len(cases)) as pool:
        futures = {name: pool.submit(runner, *args)
                   for name, args in cases.items()}
        return {name: future.result() for name, future in futures.items()}


def has_traceback(text: str) -> bool:
    """True if a Python stack trace leaked into the output."""
    return "Traceback (most recent call last)" in text
