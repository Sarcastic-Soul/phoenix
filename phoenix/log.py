"""One-line, timestamped log output shared by every process."""

import sys
import time


def say(role: str, message: str) -> None:
    """Prints `HH:MM:SS role | message` and flushes at once.

    Flushing matters: processes get killed with no warning, and a buffered
    line would be lost with them.
    """
    stamp = time.strftime("%H:%M:%S")
    sys.stdout.write(f"{stamp} {role:<12} | {message}\n")
    sys.stdout.flush()
