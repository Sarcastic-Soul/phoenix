"""Crash-point matrix: kill a worker at each exact failure window.

For every step of a transfer, and for both sides of its side effect, every
worker dies the first time it reaches that point. The step is then redone by
a restarted worker. Each run must still pass every invariant.

* "before": the worker dies before calling the ledger. The redo is the
  first real attempt, so nothing needs deduplicating.
* "after": the worker dies after the ledger applied the change but before
  the coordinator heard about it. The redo must be caught by the ledger's
  idempotency check, or the money moves twice.
"""

import os
import subprocess
import sys
import tempfile
import unittest

_PROJECT_ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
_STEPS = ("debit", "credit", "notify")


def _run_demo(*extra_args: str) -> subprocess.CompletedProcess:
    with tempfile.TemporaryDirectory() as data_dir:
        env = dict(os.environ, PYTHONPATH=_PROJECT_ROOT)
        return subprocess.run(
            [sys.executable, "-m", "phoenix", "--data-dir", data_dir,
             "demo", "--exit", "--workflows", "2", "--seed", "9",
             *extra_args],
            capture_output=True, text=True, env=env, timeout=240,
            check=False)


class CrashPointTest(unittest.TestCase):

    def test_every_crash_point_still_passes(self) -> None:
        for step in _STEPS:
            for when in ("before", "after"):
                with self.subTest(crash_at=f"{step}:{when}"):
                    result = _run_demo("--crash-at", f"{step}:{when}")
                    output = result.stdout + result.stderr
                    self.assertEqual(result.returncode, 0, output)
                    self.assertIn("CRASH", output)
                    if when == "after":
                        # The redo reached the ledger and was deduplicated.
                        self.assertNotIn(" 0 deduped", output)

    def test_bad_crash_point_is_a_usage_error(self) -> None:
        env = dict(os.environ, PYTHONPATH=_PROJECT_ROOT)
        result = subprocess.run(
            [sys.executable, "-m", "phoenix", "demo", "--crash-at", "debit"],
            capture_output=True, text=True, env=env, timeout=30, check=False)
        self.assertEqual(result.returncode, 2)
        self.assertIn("STEP:before or STEP:after", result.stderr)


if __name__ == "__main__":
    unittest.main()
