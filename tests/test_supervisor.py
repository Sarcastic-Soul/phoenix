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


if __name__ == "__main__":
    unittest.main()
