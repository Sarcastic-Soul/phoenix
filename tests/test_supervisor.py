"""Tests for the supervisor's data-directory lock.

The lock must hold even when several supervisors start at the same moment,
so these tests use real processes started together.
"""

import concurrent.futures
import contextlib
import os
import subprocess
import sys
import tempfile
import time
import unittest
from typing import List

from phoenix import supervisor
from tests import support

# Takes the lock, reports, then holds it long enough for the others to try.
_CONTENDER = """
import sys, time
from phoenix import supervisor
system = supervisor.Supervisor(supervisor.Options(sys.argv[1]))
start_at = float(sys.argv[2])
time.sleep(max(0.0, start_at - time.time()))
try:
    system.acquire_lock()
except supervisor.StartupError:
    print("lost", flush=True)
else:
    print("won", flush=True)
    time.sleep(1.5)
    system.stop()
"""


def _race(data_dir: str, contenders: int = 4) -> List[str]:
    start_at = str(time.time() + 1.0)  # Everyone starts together.
    procs = [subprocess.Popen([sys.executable, "-c", _CONTENDER, data_dir,
                               start_at], stdout=subprocess.PIPE, text=True,
                              env=support.env())
             for _ in range(contenders)]
    return sorted(proc.communicate(timeout=30)[0].strip() for proc in procs)


class LockTest(unittest.TestCase):

    def test_only_one_of_several_simultaneous_starts_wins(self) -> None:
        # Three separate races, in three folders, at the same time.
        with contextlib.ExitStack() as stack:
            dirs = [stack.enter_context(tempfile.TemporaryDirectory())
                    for _ in range(3)]
            with concurrent.futures.ThreadPoolExecutor(3) as pool:
                outcomes = list(pool.map(_race, dirs))
        for outcome in outcomes:
            self.assertEqual(outcome, ["lost", "lost", "lost", "won"])

    def test_lock_left_by_a_dead_supervisor_is_taken_over_once(self) -> None:
        dead = subprocess.Popen([sys.executable, "-c", "pass"])
        dead.wait()
        with tempfile.TemporaryDirectory() as data_dir:
            with open(os.path.join(data_dir, supervisor.LOCK_FILE), "w",
                      encoding="utf-8") as fh:
                fh.write(str(dead.pid))
            self.assertEqual(_race(data_dir), ["lost", "lost", "lost", "won"])

    def test_refused_start_leaves_the_running_systems_files(self) -> None:
        with tempfile.TemporaryDirectory() as data_dir:
            lock = os.path.join(data_dir, supervisor.LOCK_FILE)
            cluster = os.path.join(data_dir, supervisor.CLUSTER_FILE)
            for path, text in ((lock, str(os.getppid())), (cluster, "{}")):
                with open(path, "w", encoding="utf-8") as fh:
                    fh.write(text)
            second = supervisor.Supervisor(supervisor.Options(data_dir))
            with self.assertRaises(supervisor.StartupError):
                second.start()
            second.stop()  # What `up` does in its finally block.
            self.assertTrue(os.path.exists(lock))
            self.assertTrue(os.path.exists(cluster))


class DataDirTest(unittest.TestCase):

    def test_fresh_start_refuses_to_wipe_a_live_system(self) -> None:
        with tempfile.TemporaryDirectory() as data_dir:
            db = os.path.join(data_dir, "coordinator.db")
            for path, text in ((db, "data"),
                               (os.path.join(data_dir, supervisor.LOCK_FILE),
                                str(os.getppid()))):
                with open(path, "w", encoding="utf-8") as fh:
                    fh.write(text)
            with self.assertRaises(supervisor.StartupError):
                supervisor.reset_data_dir(data_dir)
            self.assertTrue(os.path.exists(db))

    def test_data_dir_that_is_a_file_is_a_clear_error(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            path = os.path.join(tmp, "not-a-folder")
            with open(path, "w", encoding="utf-8") as fh:
                fh.write("x")
            with self.assertRaises(supervisor.StartupError) as caught:
                supervisor.Supervisor(supervisor.Options(path))
            self.assertIn("is a file", str(caught.exception))


class BackoffTest(unittest.TestCase):
    """The restart delay after each death of one process."""

    def setUp(self) -> None:
        self.backoff = supervisor.Backoff()

    def _delays(self, deaths: int, expected: bool = False,
                uptime: float = 1.0) -> List[float]:
        return [self.backoff.on_death("coordinator", expected, uptime)
                for _ in range(deaths)]

    def test_crash_loop_backs_off_up_to_five_seconds(self) -> None:
        self.assertEqual(self._delays(8),
                         [0.5, 0.5, 0.5, 1.0, 2.0, 4.0, 5.0, 5.0])

    def test_kills_do_not_slow_restarts(self) -> None:
        self.assertEqual(self._delays(6, expected=True), [0.5] * 6)

    def test_a_long_healthy_run_resets_the_backoff(self) -> None:
        self._delays(6)
        self.assertEqual(
            self._delays(1, uptime=supervisor.HEALTHY_UPTIME_SECONDS), [0.5])

    def test_processes_back_off_separately(self) -> None:
        self._delays(6)
        self.assertEqual(self.backoff.on_death("ledger", False, 1.0), 0.5)

    def test_kills_and_injected_crashes_are_expected_exits(self) -> None:
        for code in (-9, -15, 137, 15):
            with self.subTest(code=code):
                self.assertTrue(supervisor.is_expected_exit(code))
        for code in (0, 1, 2):
            with self.subTest(code=code):
                self.assertFalse(supervisor.is_expected_exit(code))


if __name__ == "__main__":
    unittest.main()
