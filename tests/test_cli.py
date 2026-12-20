"""Tests for the command-line interface.

The smoke tests check the CLI starts on a fresh clone. The live test drives
a real system through every command, the way a judge would, and then kills
the supervisor with SIGKILL to check that no process is left behind.
"""

import glob
import json
import os
import signal
import subprocess
import sys
import tempfile
import time
import unittest
from typing import Any, Dict, List

import phoenix
from phoenix import __main__ as cli
from phoenix import httpkit
from phoenix import procutil
from tests import support


class CliTest(unittest.TestCase):
    """Checks the CLI starts on a fresh clone."""

    def test_version_flag_prints_version(self) -> None:
        result = subprocess.run(
            [sys.executable, "-m", "phoenix", "--version"],
            capture_output=True, text=True, check=False, timeout=30,
            env=support.env())
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertIn(phoenix.__version__, result.stdout)

    def test_no_arguments_prints_help_and_succeeds(self) -> None:
        self.assertEqual(cli.main([]), 0)

    def test_unknown_flag_is_a_usage_error(self) -> None:
        with self.assertRaises(SystemExit) as caught:
            cli.main(["--no-such-flag"])
        self.assertEqual(caught.exception.code, 2)

    def test_bad_numbers_are_usage_errors(self) -> None:
        for args in (["chaos", "--duration", "nan"],
                     ["chaos", "--duration", "inf"],
                     ["chaos", "--kill-every", "0"],
                     ["chaos", "--rate", "1e9"],
                     ["demo", "--workers", "0"],
                     ["demo", "--stall", "1.5"]):
            with self.subTest(args=args):
                with self.assertRaises(SystemExit) as caught:
                    cli.main(args)
                self.assertEqual(caught.exception.code, 2)

    def test_commands_without_a_system_exit_4(self) -> None:
        with tempfile.TemporaryDirectory() as data_dir:
            for command in (["status"], ["audit"], ["kill", "worker"]):
                with self.subTest(command=command):
                    result = self._phoenix(data_dir, *command)
                    self.assertEqual(result.returncode,
                                     support.EXIT_NOT_RUNNING)
                    self.assertFalse(support.has_traceback(result.stderr))

    def test_corrupt_cluster_file_is_reported_not_crashed(self) -> None:
        with tempfile.TemporaryDirectory() as data_dir:
            for content in ("{not json", "[]", '{"pids": {}}'):
                with self.subTest(content=content):
                    with open(os.path.join(data_dir, "cluster.json"), "w",
                              encoding="utf-8") as fh:
                        fh.write(content)
                    result = self._phoenix(data_dir, "status")
                    self.assertEqual(result.returncode,
                                     support.EXIT_NOT_RUNNING)
                    self.assertFalse(support.has_traceback(result.stderr))

    @staticmethod
    def _phoenix(data_dir: str, *args: str) -> subprocess.CompletedProcess:
        return subprocess.run(
            [sys.executable, "-m", "phoenix", "--data-dir", data_dir, *args],
            capture_output=True, text=True, env=support.env(), timeout=60,
            check=False)


class LiveSystemTest(unittest.TestCase):
    """`up` in the background, then every other command against it."""

    def setUp(self) -> None:
        # Windows can hold a file open for a moment after its process
        # exits; don't fail the test over the temp folder.
        tmp = tempfile.TemporaryDirectory(ignore_cleanup_errors=True)
        self.addCleanup(tmp.cleanup)
        self.data_dir = tmp.name
        self.log = open(os.path.join(tmp.name, "up.log"), "w+",
                        encoding="utf-8")
        self.addCleanup(self.log.close)
        self.up = subprocess.Popen(
            [sys.executable, "-m", "phoenix", "--data-dir", self.data_dir,
             "up", "--fresh"],
            stdout=self.log, stderr=subprocess.STDOUT, env=support.env())
        self.addCleanup(self._kill_everything)
        self.cluster = self._wait_for_cluster()

    def _wait_for_cluster(self) -> Dict[str, Any]:
        path = os.path.join(self.data_dir, "cluster.json")
        deadline = time.monotonic() + 30
        while time.monotonic() < deadline:
            if os.path.exists(path):
                with open(path, encoding="utf-8") as fh:
                    return json.load(fh)
            if self.up.poll() is not None:
                break
            time.sleep(0.1)
        self.log.seek(0)
        self.fail(f"system did not start:\n{self.log.read()}")

    def _children(self) -> List[int]:
        """Every child pid seen: at start-up and in the latest cluster.json.

        A child restarted after `kill worker` has a new pid, so the list
        from start-up alone would miss it.
        """
        pids = set(self.cluster["pids"].values())
        try:
            with open(os.path.join(self.data_dir, "cluster.json"),
                      encoding="utf-8") as fh:
                pids.update(json.load(fh)["pids"].values())
        except (OSError, ValueError, KeyError):
            pass
        return sorted(pids)

    def _kill_everything(self) -> None:
        children = self._children()  # Read before the supervisor goes.
        if self.up.poll() is None:
            self.up.kill()
        self.up.wait(timeout=10)
        deadline = time.monotonic() + 10
        while (any(procutil.pid_alive(pid) for pid in children)
               and time.monotonic() < deadline):
            time.sleep(0.1)
        for pid in children:  # Last resort; should not be needed.
            if procutil.pid_alive(pid):
                os.kill(pid, getattr(signal, "SIGKILL", signal.SIGTERM))

    def phoenix(self, *args: str) -> subprocess.CompletedProcess:
        result = subprocess.run(
            [sys.executable, "-m", "phoenix", "--data-dir", self.data_dir,
             *args], capture_output=True, text=True, env=support.env(),
            timeout=60, check=False)
        self.assertFalse(support.has_traceback(result.stdout + result.stderr),
                         result.stdout + result.stderr)
        return result

    def test_every_command_against_a_live_system(self) -> None:
        example = os.path.join(support.PROJECT_ROOT, "examples",
                               "transfer.json")
        result = self.phoenix("submit", example, "--count", "3")
        self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
        self.assertEqual(result.stdout.count("submitted:"), 3)

        bad_files = sorted(glob.glob(os.path.join(
            support.PROJECT_ROOT, "examples", "bad", "*.json")))
        self.assertGreaterEqual(len(bad_files), 5)
        for path in bad_files:
            with self.subTest(bad=os.path.basename(path)):
                result = self.phoenix("submit", path)
                self.assertEqual(result.returncode, 1,
                                 result.stdout + result.stderr)

        result = self.phoenix("kill", "worker")
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertEqual(self.phoenix("kill", "nobody").returncode, 1)

        # Internal routes refuse callers without this run's token.
        status, _ = httpkit.call("POST", self.cluster["coordinator_url"] +
                                 "/claim", {"worker": "intruder"})
        self.assertEqual(status, 401)

        # A second system on the same data directory is refused.
        second = self.phoenix("up")
        self.assertEqual(second.returncode, 1)
        self.assertIn("already running", second.stderr)
        # ...and it must not have touched the running system's files.
        self.assertEqual(self.phoenix("status").returncode, 0)

        deadline = time.monotonic() + 60
        while True:
            audit = self.phoenix("audit")
            if audit.returncode == 0 or time.monotonic() > deadline:
                break
            time.sleep(0.5)
        self.assertEqual(audit.returncode, 0, audit.stdout)
        self.assertIn("3/3 completed", audit.stdout)

        status = self.phoenix("status")
        self.assertEqual(status.returncode, 0)
        self.assertIn("3 completed", status.stdout)

    def test_children_exit_when_the_supervisor_is_killed(self) -> None:
        self.up.kill()  # SIGKILL: the supervisor gets no chance to clean up.
        self.up.wait(timeout=10)
        deadline = time.monotonic() + 10
        alive = self._children()
        while alive and time.monotonic() < deadline:
            time.sleep(0.2)
            alive = [pid for pid in alive if procutil.pid_alive(pid)]
        self.assertEqual(alive, [], "orphaned processes survived")
        # cluster.json is left behind, but commands see it is stale.
        result = self.phoenix("status")
        self.assertEqual(result.returncode, support.EXIT_NOT_RUNNING)


if __name__ == "__main__":
    unittest.main()
