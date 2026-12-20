"""Tests for the supervisor's data-directory lock.

The lock must hold even when several supervisors start at the same moment,
so these tests use real processes started together.
"""

import os
import subprocess
import sys
import tempfile
import time
import unittest
from typing import List
from unittest import mock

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
    system._acquire_lock()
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
        for _ in range(3):
            with tempfile.TemporaryDirectory() as data_dir:
                self.assertEqual(_race(data_dir),
                                 ["lost", "lost", "lost", "won"])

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


class _DeadChild:
    """Stands in for a Popen that has already exited."""

    def __init__(self, code: int) -> None:
        self.returncode = code
        self.pid = 0

    def poll(self) -> int:
        return self.returncode


class BackoffTest(unittest.TestCase):
    """watch_once with fake children and a fake clock."""

    def setUp(self) -> None:
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.system = supervisor.Supervisor(
            supervisor.Options(tmp.name, quiet=True))
        self.now = 1000.0
        self.exit_code = 1
        clock = mock.patch.object(supervisor.time, "monotonic",
                                  lambda: self.now)
        clock.start()
        self.addCleanup(clock.stop)
        self.system._spawn = self._spawn  # type: ignore[assignment]
        self.system._write_cluster_file = lambda: None  # type: ignore
        self._spawn("coordinator")

    def _spawn(self, name: str) -> None:
        self.system._children[name] = _DeadChild(self.exit_code)
        self.system._started_at[name] = self.now

    def _next_delay(self) -> float:
        """Lets the dead child be noticed, then restarted; returns the wait."""
        self.system.watch_once()
        due = self.system._restart_due["coordinator"]
        delay = due - self.now
        self.now = due
        self.system.watch_once()
        self.assertNotIn("coordinator", self.system._restart_due)
        return delay

    def test_crash_loop_backs_off_up_to_five_seconds(self) -> None:
        delays = [self._next_delay() for _ in range(8)]
        self.assertEqual(delays, [0.5, 0.5, 0.5, 1.0, 2.0, 4.0, 5.0, 5.0])

    def test_kills_do_not_slow_restarts(self) -> None:
        self.exit_code = -9  # SIGKILL, as chaos and `phoenix kill` do.
        delays = [self._next_delay() for _ in range(6)]
        self.assertEqual(delays, [0.5] * 6)

    def test_a_long_healthy_run_resets_the_backoff(self) -> None:
        for _ in range(6):
            self._next_delay()
        self.now += supervisor.HEALTHY_UPTIME_SECONDS
        self.assertEqual(self._next_delay(), 0.5)


if __name__ == "__main__":
    unittest.main()
