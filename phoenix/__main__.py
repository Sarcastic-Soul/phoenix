"""Command-line entry point: `python3 -m phoenix <command>`.

Subcommands are added as each part of the system lands. For now this checks
the Python version and prints the version, so a fresh clone can confirm the
toolchain works before anything else runs.
"""

import argparse
import sys
from typing import List, Optional

import phoenix


def _check_python_version() -> None:
    """Exits with a friendly message if Python is too old.

    Raises:
        SystemExit: If the running interpreter is older than MIN_PYTHON.
    """
    if sys.version_info < phoenix.MIN_PYTHON:
        wanted = ".".join(str(part) for part in phoenix.MIN_PYTHON)
        found = ".".join(str(part) for part in sys.version_info[:3])
        sys.stderr.write(
            f"PHOENIX needs Python {wanted} or newer, found {found}.\n")
        raise SystemExit(1)


def build_parser() -> argparse.ArgumentParser:
    """Builds the top-level argument parser.

    Returns:
        The configured parser.
    """
    parser = argparse.ArgumentParser(
        prog="phoenix",
        description=(
            "A durable workflow engine you can kill -9, plus a chaos "
            "verifier that proves it."),
    )
    parser.add_argument(
        "--version", action="version",
        version=f"phoenix {phoenix.__version__}")
    return parser


def main(argv: Optional[List[str]] = None) -> int:
    """Runs the CLI.

    Args:
        argv: Arguments without the program name. Defaults to sys.argv[1:].

    Returns:
        The process exit code.
    """
    _check_python_version()
    parser = build_parser()
    parser.parse_args(argv)
    parser.print_help()
    return 0


if __name__ == "__main__":
    sys.exit(main())
