"""Tests for the chaos verifier.

The kill schedule is pure, so it is tested directly. The full run is tested
end to end, once safe (must PASS) and once unsafe (must FAIL), because a
verifier that never fails proves nothing.
"""

import os
import subprocess
import sys
import tempfile
import unittest

from phoenix import chaos

_PROJECT_ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
_WORKERS = ["worker-1", "worker-2", "worker-3"]


class KillScheduleTest(unittest.TestCase):

    def test_same_seed_gives_same_schedule(self) -> None:
        self.assertEqual(chaos.kill_schedule(7, 60, 2.0, _WORKERS),
                         chaos.kill_schedule(7, 60, 2.0, _WORKERS))

    def test_different_seeds_give_different_schedules(self) -> None:
        self.assertNotEqual(chaos.kill_schedule(7, 60, 2.0, _WORKERS),
                            chaos.kill_schedule(8, 60, 2.0, _WORKERS))

    def test_kills_stay_inside_the_window_in_time_order(self) -> None:
        schedule = chaos.kill_schedule(3, 30, 1.0, _WORKERS)
        moments = [moment for moment, _ in schedule]
        self.assertEqual(moments, sorted(moments))
        self.assertTrue(all(0 < moment < 30 for moment in moments))

    def test_targets_are_real_processes(self) -> None:
        schedule = chaos.kill_schedule(5, 300, 1.0, _WORKERS)
        targets = {target for _, target in schedule}
        self.assertTrue(targets <= set(_WORKERS) | {"coordinator", "ledger"})
        # Over 300 seconds every kind of target should come up.
        self.assertIn("coordinator", targets)
        self.assertIn("ledger", targets)

    def test_window_shorter_than_first_gap_has_no_kills(self) -> None:
        self.assertEqual(chaos.kill_schedule(1, 0.1, 10.0, _WORKERS), [])


def _run_chaos(*extra_args: str) -> subprocess.CompletedProcess:
    with tempfile.TemporaryDirectory() as data_dir:
        env = dict(os.environ, PYTHONPATH=_PROJECT_ROOT)
        return subprocess.run(
            [sys.executable, "-m", "phoenix", "--data-dir", data_dir,
             "chaos", "--duration", "8", "--kill-every", "1",
             "--rate", "2", *extra_args],
            capture_output=True, text=True, env=env, timeout=300,
            check=False)


class ChaosRunTest(unittest.TestCase):

    def test_safe_run_passes(self) -> None:
        result = _run_chaos("--seed", "4")
        self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
        self.assertIn("kill -9", result.stdout)
        self.assertIn("PASS  no effect applied twice", result.stdout)

    def test_unsafe_run_is_caught(self) -> None:
        # A high crash-after-effect rate makes duplicates certain in practice:
        # 16 workflows are 48 steps, and at 50% "no crash at all" is about a
        # 1-in-280-trillion event.
        result = _run_chaos("--seed", "4", "--unsafe",
                            "--crash-after-effect", "0.5")
        self.assertEqual(result.returncode, 3, result.stdout + result.stderr)
        self.assertIn("FAIL  no effect applied twice", result.stdout)
        self.assertIn("repeat these faults with", result.stdout)


if __name__ == "__main__":
    unittest.main()
