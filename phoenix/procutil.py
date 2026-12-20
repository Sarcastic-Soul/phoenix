"""Process helpers that work the same on Linux, macOS and Windows.

Two jobs:

* `pid_alive` tells whether a process id belongs to a running process.
  On Windows this must not use os.kill(pid, 0): there, os.kill with any
  signal other than Ctrl-C/Ctrl-Break calls TerminateProcess, so the
  "check" would kill the process. Windows uses the Win32 API via ctypes.
* `exit_when_parent_dies` stops a child process if its supervisor is gone,
  e.g. after `kill -9` on the supervisor. Without it, the coordinator,
  ledger and workers would keep running with nobody watching them.
"""

import os
import sys
import threading
import time

_POLL_SECONDS = 1.0


def pid_alive(pid: int) -> bool:
    """Returns True if a process with this id is running."""
    if pid <= 0:
        return False
    if sys.platform == "win32":
        return _windows_pid_alive(pid)
    try:
        os.kill(pid, 0)  # Signal 0 checks existence and sends nothing.
    except ProcessLookupError:
        return False
    except PermissionError:
        return True  # Exists, but belongs to another user.
    except OSError:
        return False
    return not _is_zombie(pid)


def _is_zombie(pid: int) -> bool:
    """True if `pid` has exited but its parent has not reaped it yet.

    Such a process still answers signal 0. Linux shows it in /proc; on
    other systems we cannot tell cheaply, so assume it is alive.
    """
    try:
        with open(f"/proc/{pid}/stat", encoding="utf-8") as fh:
            # Format: "pid (name) STATE ...". The name may hold spaces.
            return fh.read().rsplit(")", 1)[1].split()[0] == "Z"
    except (OSError, IndexError):
        return False


def _windows_pid_alive(pid: int) -> bool:
    import ctypes  # pylint: disable=import-outside-toplevel
    from ctypes import wintypes  # pylint: disable=import-outside-toplevel
    synchronize = 0x00100000
    query_limited_information = 0x1000
    wait_timeout = 0x102
    error_access_denied = 5
    kernel32 = ctypes.WinDLL("kernel32", use_last_error=True)
    kernel32.OpenProcess.restype = wintypes.HANDLE
    kernel32.OpenProcess.argtypes = (wintypes.DWORD, wintypes.BOOL,
                                     wintypes.DWORD)
    kernel32.WaitForSingleObject.restype = wintypes.DWORD
    kernel32.WaitForSingleObject.argtypes = (wintypes.HANDLE, wintypes.DWORD)
    kernel32.CloseHandle.argtypes = (wintypes.HANDLE,)
    handle = kernel32.OpenProcess(
        synchronize | query_limited_information, False, pid)
    if not handle:
        # Access denied means it exists but belongs to someone else.
        return ctypes.get_last_error() == error_access_denied
    try:
        # Still running if waiting on it with zero timeout times out.
        return kernel32.WaitForSingleObject(handle, 0) == wait_timeout
    finally:
        kernel32.CloseHandle(handle)


def exit_when_parent_dies(parent_pid: int) -> None:
    """Starts a background thread that exits this process if the parent dies.

    Args:
        parent_pid: The supervisor's process id.
    """
    def watch() -> None:
        while True:
            time.sleep(_POLL_SECONDS)
            # On Linux and macOS an orphan is re-parented, so its parent id
            # changes. On Windows parent ids are not updated, so ask
            # whether the parent process is still running.
            if sys.platform == "win32":
                gone = not pid_alive(parent_pid)
            else:
                gone = os.getppid() != parent_pid
            if gone:
                os._exit(0)  # pylint: disable=protected-access

    threading.Thread(target=watch, daemon=True,
                     name="parent-watchdog").start()
