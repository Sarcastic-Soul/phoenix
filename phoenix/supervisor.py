"""Starts every PHOENIX process and restarts any that die.

This plays the part systemd or Kubernetes plays in production: it does not
know anything about workflows, it just keeps processes running. Recovery
after a crash is the job of the restarted process and its database.

The ledger, the coordinator and each worker are separate OS processes,
started with the same Python interpreter. Ports are picked once at start-up
and reused on every restart, so workers can find a restarted coordinator.
A `cluster.json` file in the data directory records ports and process ids,
so other commands (`status`, `kill`, `audit`) can find the running system.
"""

import json
import os
import subprocess
import sys
import threading
import time
from typing import Dict, List, Optional

from phoenix import httpkit
from phoenix import log

CLUSTER_FILE = "cluster.json"
RESTART_DELAY_SECONDS = 0.5
# Files `--fresh` may delete. Nothing else in the data directory is touched.
_OWNED_FILES = (
    "coordinator.db", "coordinator.db-wal", "coordinator.db-shm",
    "ledger.db", "ledger.db-wal", "ledger.db-shm", CLUSTER_FILE,
)


class StartupError(OSError):
    """A service did not come up in time."""


class Options:
    """Settings for one supervised run.

    Attributes:
        data_dir: Where databases and cluster.json live.
        workers: Number of worker processes.
        unsafe: Start the ledger with fencing and dedup turned off.
        crash_after_effect: Per-step chance a worker exits after the effect.
        stall: Per-step chance a worker freezes past its lease.
        seed: Seed for worker fault injection. Each worker, and each restart
            of it, derives its own seed from this one.
        quiet: Hide the child processes' log lines (errors still show).
        crash_at: "STEP:before" or "STEP:after" crash point for workers.
    """

    def __init__(self, data_dir: str, workers: int = 3, unsafe: bool = False,
                 crash_after_effect: float = 0.0, stall: float = 0.0,
                 seed: Optional[int] = None, quiet: bool = False,
                 crash_at: Optional[str] = None) -> None:
        self.data_dir = data_dir
        self.workers = workers
        self.unsafe = unsafe
        self.crash_after_effect = crash_after_effect
        self.stall = stall
        self.seed = seed
        self.quiet = quiet
        self.crash_at = crash_at


def reset_data_dir(data_dir: str) -> None:
    """Deletes only the files PHOENIX itself creates in `data_dir`."""
    for name in _OWNED_FILES:
        path = os.path.join(data_dir, name)
        if os.path.exists(path):
            os.remove(path)


def read_cluster(data_dir: str) -> Dict:
    """Loads cluster.json written by a running supervisor.

    Raises:
        FileNotFoundError: If no system has been started in `data_dir`.
    """
    with open(os.path.join(data_dir, CLUSTER_FILE), encoding="utf-8") as fh:
        return json.load(fh)


class Supervisor:
    """Owns the child processes of one PHOENIX system."""

    def __init__(self, options: Options) -> None:
        self.options = options
        os.makedirs(options.data_dir, exist_ok=True)
        self.ledger_port = httpkit.free_port()
        self.coordinator_port = httpkit.free_port()
        self.ledger_url = f"http://127.0.0.1:{self.ledger_port}"
        self.coordinator_url = f"http://127.0.0.1:{self.coordinator_port}"
        self._children: Dict[str, subprocess.Popen] = {}
        self._restarts: Dict[str, int] = {}
        self._lock = threading.Lock()
        self._stopping = threading.Event()

    def _command(self, name: str) -> List[str]:
        """The command line that (re)starts the named process."""
        base = [sys.executable, "-m", "phoenix", "_run"]
        opts = self.options
        if name == "ledger":
            cmd = base + ["ledger", "--port", str(self.ledger_port),
                          "--db", os.path.join(opts.data_dir, "ledger.db")]
            return cmd + (["--unsafe"] if opts.unsafe else [])
        if name == "coordinator":
            return base + ["coordinator", "--port", str(self.coordinator_port),
                           "--db", os.path.join(opts.data_dir,
                                                "coordinator.db")]
        number = int(name.rsplit("-", 1)[1])
        cmd = base + ["worker", "--name", name,
                      "--coordinator", self.coordinator_url,
                      "--ledger", self.ledger_url,
                      "--crash-after-effect", str(opts.crash_after_effect),
                      "--stall", str(opts.stall)]
        if opts.crash_at:
            cmd += ["--crash-at", opts.crash_at]
        if opts.seed is not None:
            # A different seed per restart too, so a restarted worker does
            # not replay the exact same faults forever.
            restarts = self._restarts.get(name, 0)
            cmd += ["--seed", str(opts.seed * 1000 + number * 100 + restarts)]
        return cmd

    def names(self) -> List[str]:
        """Every supervised process name, in start order."""
        workers = [f"worker-{n}" for n in range(1, self.options.workers + 1)]
        return ["ledger", "coordinator"] + workers

    def start(self) -> None:
        """Starts every process and waits until both services answer."""
        for name in self.names():
            self._spawn(name)
        for url in (self.ledger_url, self.coordinator_url):
            self._wait_healthy(url)
        self._write_cluster_file()

    def _spawn(self, name: str) -> None:
        with self._lock:
            self._children[name] = subprocess.Popen(
                self._command(name),
                stdout=subprocess.DEVNULL if self.options.quiet else None)

    @staticmethod
    def _wait_healthy(url: str, timeout: float = 15.0) -> None:
        deadline = time.monotonic() + timeout
        while time.monotonic() < deadline:
            try:
                status, _ = httpkit.call("GET", url + "/health", timeout=1.0)
                if status == 200:
                    return
            except httpkit.Unreachable:
                pass
            time.sleep(0.1)
        raise StartupError(
            f"{url} did not answer within {timeout:.0f}s; see the log above")

    def _write_cluster_file(self) -> None:
        with self._lock:
            pids = {name: child.pid for name, child in self._children.items()}
        info = {
            "supervisor_pid": os.getpid(),
            "coordinator_url": self.coordinator_url,
            "ledger_url": self.ledger_url,
            "dashboard_url": self.coordinator_url + "/",
            "pids": pids,
            "unsafe": self.options.unsafe,
        }
        path = os.path.join(self.options.data_dir, CLUSTER_FILE)
        tmp = path + ".tmp"
        with open(tmp, "w", encoding="utf-8") as fh:
            json.dump(info, fh, indent=2)
        os.replace(tmp, path)  # Atomic, so readers never see half a file.

    def kill(self, name: str) -> bool:
        """Hard-kills one process (SIGKILL, or TerminateProcess on Windows).

        Returns:
            True if a running process was killed.
        """
        with self._lock:
            child = self._children.get(name)
        if child is None or child.poll() is not None:
            return False
        child.kill()
        return True

    def watch_once(self) -> None:
        """Restarts any process that has exited. Call this in a loop."""
        with self._lock:
            dead = [(name, child.returncode)
                    for name, child in self._children.items()
                    if child.poll() is not None]
        for name, code in dead:
            if self._stopping.is_set():
                return
            if not self.options.quiet:
                log.say("supervisor", f"{name} died (exit {code}); restarting")
            time.sleep(RESTART_DELAY_SECONDS)
            self._restarts[name] = self._restarts.get(name, 0) + 1
            self._spawn(name)
        if dead:
            self._write_cluster_file()

    def run_forever(self) -> None:
        """Watches children until interrupted (Ctrl-C)."""
        try:
            while not self._stopping.is_set():
                self.watch_once()
                time.sleep(0.1)
        except KeyboardInterrupt:
            pass
        finally:
            self.stop()

    def stop(self) -> None:
        """Stops every child: politely first, then by force."""
        self._stopping.set()
        with self._lock:
            children = list(self._children.values())
        for child in children:
            if child.poll() is None:
                child.terminate()
        deadline = time.monotonic() + 3
        for child in children:
            try:
                child.wait(timeout=max(0.1, deadline - time.monotonic()))
            except subprocess.TimeoutExpired:
                child.kill()
                child.wait()
        cluster = os.path.join(self.options.data_dir, CLUSTER_FILE)
        if os.path.exists(cluster):
            os.remove(cluster)
