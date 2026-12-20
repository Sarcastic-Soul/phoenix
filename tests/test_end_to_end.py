"""End-to-end tests: real processes, real crashes, real audit.

Each test runs `python -m phoenix demo --exit` in a temporary directory and
checks the exit code. They are slower than the unit tests (tens of seconds)
because workers really die and leases really expire.
"""

import os
import subprocess
import sys
import tempfile
import unittest

_PROJECT_ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
_EXIT_INVARIANT_FAILED = 3


def _run_demo(*extra_args: str) -> subprocess.CompletedProcess:
    with tempfile.TemporaryDirectory() as data_dir:
        env = dict(os.environ, PYTHONPATH=_PROJECT_ROOT)
        return subprocess.run(
            [sys.executable, "-m", "phoenix", "--data-dir", data_dir,
             "demo", "--exit", *extra_args],
            capture_output=True, text=True, env=env, timeout=240,
            check=False)


class EndToEndTest(unittest.TestCase):

    def test_clean_run_passes_every_invariant(self) -> None:
        result = _run_demo("--workflows", "5", "--seed", "1")
        self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
        self.assertIn("PASS  money conserved", result.stdout)

    def test_crashing_and_stalling_workers_still_pass(self) -> None:
        result = _run_demo("--workflows", "10", "--seed", "2",
                           "--crash-after-effect", "0.2", "--stall", "0.1")
        self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
        self.assertIn("CRASH injected", result.stdout)

    def test_unsafe_ledger_is_caught_applying_effects_twice(self) -> None:
        # With fencing and dedup off, a worker that dies after the effect
        # gets its step redone and the effect lands twice. The audit must
        # notice. 30 steps at a 30% crash rate make "no crash at all" a
        # roughly 1-in-40,000 event.
        result = _run_demo("--workflows", "10", "--seed", "2", "--unsafe",
                           "--crash-after-effect", "0.3")
        self.assertEqual(result.returncode, _EXIT_INVARIANT_FAILED,
                         result.stdout + result.stderr)
        self.assertIn("FAIL  no effect applied twice", result.stdout)


if __name__ == "__main__":
    unittest.main()
