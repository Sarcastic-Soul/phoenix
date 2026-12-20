"""Starts every PHOENIX process and restarts any that die.

This plays the part systemd or Kubernetes plays in production: it does not
know anything about workflows, it just keeps processes running. Recovery
after a crash is the job of the restarted process and its database.

The ledger, the coordinator and each worker are separate OS processes,
started with the same Python interpreter. Ports are picked once at start-up
and reused on every restart, so workers can find a restarted coordinator.
A `cluster.json` file in the data directory records ports and process ids,
so other commands (`status`, `kill`, `audit`) can find the running system.

Safety rails:

* A `supervisor.lock` file holds the supervisor's pid, so two systems
  cannot share one data directory (and `--fresh` cannot wipe a live one).
* Every child gets the supervisor's pid and exits by itself if the
  supervisor dies, so a `kill -9` on the supervisor leaves no orphans.
* Every child gets a fresh random token for this run, needed for the
  internal worker and ledger routes.
* A process that keeps dying straight after start is restarted with a
  growing delay (up to 5 s), not in a tight loop.
"""

import json
import os
import secrets
import signal
import subprocess
import sys
import threading
import time
from typing import Dict, List, Optional, Set

from phoenix import httpkit
from phoenix import log
from phoenix import procutil

CLUSTER_FILE = "cluster.json"
LOCK_FILE = "supervisor.lock"
RESTART_DELAY_SECONDS = 0.5
MAX_RESTART_DELAY_SECONDS = 5.0
# A process that lived at least this long gets its restart delay reset.
HEALTHY_UPTIME_SECONDS = 10.0
# Pause before reading the lock back, to see who won a start-up race.
LOCK_SETTLE_SECONDS = 0.2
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
        unsafe: "" for a safe ledger, or which guard to turn off:
            "dedup", "fencing" or "all".
        stall_at: Step name every worker freezes on, once per step.
        crash_after_effect: Per-step chance a worker exits after the effect.
        stall: Per-step chance a worker freezes past its lease.
        seed: Seed for worker fault injection. Each worker, and each restart
            of it, derives its own seed from this one.
        quiet: Hide the child processes' log lines (errors still show).
        crash_at: "STEP:before" or "STEP:after" crash point for workers.
    """

    def __init__(self, data_dir: str, workers: int = 3, unsafe: str = "",
                 crash_after_effect: float = 0.0, stall: float = 0.0,
                 seed: Optional[int] = None, quiet: bool = False,
                 crash_at: Optional[str] = None,
                 stall_at: Optional[str] = None) -> None:
        self.data_dir = data_dir
        self.workers = workers
        self.unsafe = unsafe
        self.crash_after_effect = crash_after_effect
        self.stall = stall
        self.seed = seed
        self.quiet = quiet
        self.crash_at = crash_at
        self.stall_at = stall_at


def _check_data_dir(data_dir: str) -> None:
    if os.path.exists(data_dir) and not os.path.isdir(data_dir):
        raise StartupError(f"data dir {data_dir!r} is a file, not a folder")


def _read_lock(data_dir: str) -> Optional[int]:
    try:
        with open(os.path.join(data_dir, LOCK_FILE), encoding="utf-8") as fh:
            return int(fh.read().strip())
    except (OSError, ValueError):
        return None


def running_supervisor(data_dir: str) -> Optional[int]:
    """Returns the pid of a live supervisor using `data_dir`, if any."""
    pid = _read_lock(data_dir)
    if pid is None or pid == os.getpid() or not procutil.pid_alive(pid):
        return None
    return pid


def _already_running(data_dir: str, pid: int) -> StartupError:
    return StartupError(
        f"a PHOENIX system is already running in {data_dir!r} (pid {pid}). "
        f"Stop it first, or use another --data-dir. If that process is not "
        f"PHOENIX, delete {os.path.join(data_dir, LOCK_FILE)}")


def reset_data_dir(data_dir: str) -> None:
    """Deletes only the files PHOENIX itself creates in `data_dir`.

    Raises:
        StartupError: If a live system is using the directory.
    """
    _check_data_dir(data_dir)
    pid = running_supervisor(data_dir)
    if pid is not None:
        raise _already_running(data_dir, pid)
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


def _replace(src: str, dst: str) -> None:
    """os.replace, retried briefly: on Windows it fails while another
    process has `dst` open."""
    for _attempt in range(40):
        try:
            os.replace(src, dst)
            return
        except PermissionError:
            time.sleep(0.05)
    os.replace(src, dst)


def restart_delay(quick_deaths: int) -> float:
    """Seconds to wait before a restart, after this many quick deaths.

    The first three restarts are quick; then each waits twice as long as
    the one before, up to MAX_RESTART_DELAY_SECONDS.
    """
    return min(RESTART_DELAY_SECONDS * 2 ** max(0, quick_deaths - 3),
               MAX_RESTART_DELAY_SECONDS)


def is_expected_exit(code: int) -> bool:
    """True for exits caused on purpose: kills and injected crashes.

    137 is an injected crash, a negative code is a signal (POSIX), and 15
    is what `phoenix kill` leaves on Windows (TerminateProcess with the
    SIGTERM number). Only an unexplained early death suggests a crash loop.
    """
    return code < 0 or code in (137, 15)


class Backoff:
    """Decides how long each dead process waits before it is restarted.

    A process that keeps dying soon after it starts waits longer each
    time, so a crash loop does not spin the CPU. A process that died on
    purpose, or after a long healthy run, is restarted quickly.
    """

    def __init__(self) -> None:
        self._quick_deaths: Dict[str, int] = {}

    def on_death(self, name: str, expected: bool, uptime: float) -> float:
        """Records one death and returns the restart delay in seconds.

        Args:
            name: The process that died.
            expected: True if it was killed on purpose.
            uptime: Seconds it had been running.
        """
        if expected or uptime >= HEALTHY_UPTIME_SECONDS:
            self._quick_deaths[name] = 0
        else:
            self._quick_deaths[name] = self._quick_deaths.get(name, 0) + 1
        return restart_delay(self._quick_deaths[name])


class Supervisor:
    """Owns the child processes of one PHOENIX system."""

    def __init__(self, options: Options) -> None:
        self.options = options
        _check_data_dir(options.data_dir)
        os.makedirs(options.data_dir, exist_ok=True)
        self.ledger_port, self.coordinator_port = httpkit.free_ports(2)
        self.ledger_url = f"http://127.0.0.1:{self.ledger_port}"
        self.coordinator_url = f"http://127.0.0.1:{self.coordinator_port}"
        # Shared only with our children, through their environment.
        self.token = secrets.token_hex(16)
        self._children: Dict[str, subprocess.Popen] = {}
        self._restarts: Dict[str, int] = {}
        self._started_at: Dict[str, float] = {}
        self._backoff = Backoff()
        self._restart_due: Dict[str, float] = {}
        self._lock = threading.Lock()
        self._stopping = threading.Event()
        self._owns_lock = False
        # Processes killed on purpose (chaos or `phoenix kill`). Their death
        # is no sign of a crash loop, so it does not slow their restart.
        self._killed_on_purpose: Set[str] = set()

    def _command(self, name: str) -> List[str]:
        """The command line that (re)starts the named process."""
        base = [sys.executable, "-m", "phoenix", "_run",
                "--parent-pid", str(os.getpid())]
        opts = self.options
        if name == "ledger":
            cmd = base + ["ledger", "--port", str(self.ledger_port),
                          "--db", os.path.join(opts.data_dir, "ledger.db")]
            return cmd + (["--unsafe", opts.unsafe] if opts.unsafe else [])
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
        if opts.stall_at:
            cmd += ["--stall-at", opts.stall_at]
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
        """Starts every process and waits until both services answer.

        If anything fails part-way, every process already started is
        stopped before the error is raised, so nothing is left behind.
        """
        self.acquire_lock()  # On failure nothing was started or written.
        try:
            for name in self.names():
                self._spawn(name)
            self._wait_healthy(self.ledger_url, "ledger")
            self._wait_healthy(self.coordinator_url, "coordinator")
            self._write_cluster_file()
        except BaseException:
            self.stop()
            raise

    def acquire_lock(self) -> None:
        """Takes supervisor.lock, or fails if a live supervisor holds it.

        The pid is written to a private file first and then moved into
        place in one step, so nobody ever reads a half-written lock. If two
        supervisors start at the same moment, both move their file in and
        the last one wins; each reads the lock back after a short pause,
        and the loser steps aside.
        """
        data_dir = self.options.data_dir
        pid = running_supervisor(data_dir)
        if pid is not None:
            raise _already_running(data_dir, pid)
        path = os.path.join(data_dir, LOCK_FILE)
        tmp = f"{path}.{os.getpid()}"
        with open(tmp, "w", encoding="utf-8") as fh:
            fh.write(str(os.getpid()))
        _replace(tmp, path)
        time.sleep(LOCK_SETTLE_SECONDS)
        if _read_lock(data_dir) != os.getpid():
            raise StartupError(f"another PHOENIX system started in "
                               f"{data_dir!r} at the same moment")
        self._owns_lock = True

    def _spawn(self, name: str) -> None:
        env = dict(os.environ, **{httpkit.TOKEN_ENV: self.token})
        with self._lock:
            # Kept running on purpose; stop() reaps it.
            # pylint: disable-next=consider-using-with
            self._children[name] = subprocess.Popen(
                self._command(name), env=env,
                stdout=subprocess.DEVNULL if self.options.quiet else None)
            self._started_at[name] = time.monotonic()

    def _wait_healthy(self, url: str, role: str,
                      timeout: float = 15.0) -> None:
        deadline = time.monotonic() + timeout
        while time.monotonic() < deadline:
            with self._lock:
                child = self._children.get(role)
            if child is not None and child.poll() is not None:
                raise StartupError(f"the {role} exited during start-up "
                                   f"(code {child.returncode}); see the log "
                                   "above")
            try:
                status, body = httpkit.call("GET", url + "/health",
                                            timeout=1.0)
                # Check the role too, in case another program took the port.
                if status == 200 and isinstance(body, dict) and (
                        body.get("role") == role):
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
        # Atomic, so readers never see half a file.
        try:
            _replace(tmp, path)
        except PermissionError:
            log.say("supervisor", "could not update cluster.json (file busy)")

    def kill(self, name: str) -> bool:
        """Hard-kills one process (SIGKILL, or TerminateProcess on Windows).

        Returns:
            True if a running process was killed.
        """
        with self._lock:
            child = self._children.get(name)
        if child is None or child.poll() is not None:
            return False
        self._killed_on_purpose.add(name)
        child.kill()
        return True

    def watch_once(self) -> None:
        """Restarts processes that have exited. Call this in a loop.

        It never sleeps: a dead process gets a restart time, and a later
        call starts it once that time has come. A process that dies soon
        after starting waits twice as long each time, up to 5 s.
        """
        now = time.monotonic()
        with self._lock:
            dead = [(name, child.returncode)
                    for name, child in self._children.items()
                    if child.poll() is not None
                    and name not in self._restart_due]
        for name, code in dead:
            if self._stopping.is_set():
                return
            expected = (name in self._killed_on_purpose
                        or is_expected_exit(code))
            self._killed_on_purpose.discard(name)
            delay = self._backoff.on_death(
                name, expected, now - self._started_at.get(name, now))
            self._restart_due[name] = now + delay
            if not self.options.quiet:
                log.say("supervisor", f"{name} died (exit {code}); "
                        f"restarting in {delay:.1f}s")
        due = [name for name, at in self._restart_due.items() if at <= now]
        for name in due:
            if self._stopping.is_set():
                return
            del self._restart_due[name]
            self._restarts[name] = self._restarts.get(name, 0) + 1
            try:
                self._spawn(name)
            except OSError as err:
                # E.g. out of processes: try again later, don't give up.
                log.say("supervisor", f"could not restart {name}: {err}")
                self._restart_due[name] = now + MAX_RESTART_DELAY_SECONDS
        if due:
            self._write_cluster_file()

    def wait_for_zombies(self) -> None:
        """If workers may be frozen, waits until any freeze has ended.

        A frozen worker wakes up after its step was finished by someone
        else, and then tries to act. An audit taken before that moment
        would miss whatever it does, so wait out the longest freeze.
        """
        # pylint: disable=import-outside-toplevel
        from phoenix import coordinator
        from phoenix import worker
        opts = self.options
        if opts.stall_at:
            leases = worker.STALL_AT_LEASES
        elif opts.stall > 0:
            leases = 2
        else:
            return
        wait = leases * coordinator.lease_from_env() + 1.0
        log.say("supervisor", f"waiting {wait:g}s for frozen workers to "
                "wake up and try their late writes")
        deadline = time.monotonic() + wait
        while time.monotonic() < deadline:
            self.watch_once()
            time.sleep(0.1)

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
        """Stops every child: politely first, then by force.

        A second Ctrl-C while stopping is ignored, so it cannot cut the
        clean-up short and leave children running.
        """
        saved = {}
        if threading.current_thread() is threading.main_thread():
            for signum in (signal.SIGINT, signal.SIGTERM):
                saved[signum] = signal.signal(signum, signal.SIG_IGN)
        try:
            self._stop_children()
        finally:
            for signum, handler in saved.items():
                signal.signal(signum, handler)

    def _stop_children(self) -> None:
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
        if not self._owns_lock:
            # E.g. a second `up` refused by the lock: the files belong to
            # the system that is running, so leave them alone.
            return
        for name in (CLUSTER_FILE, LOCK_FILE):
            path = os.path.join(self.options.data_dir, name)
            try:
                os.remove(path)
            except FileNotFoundError:
                pass
            except OSError:
                pass  # e.g. Windows: another process has it open.
        self._owns_lock = False
