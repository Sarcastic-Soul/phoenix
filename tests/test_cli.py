"""Smoke tests for the command-line entry point."""

import subprocess
import sys
import unittest

import phoenix
from phoenix import __main__ as cli


class CliTest(unittest.TestCase):
    """Checks the CLI starts on a fresh clone."""

    def test_version_flag_prints_version(self) -> None:
        result = subprocess.run(
            [sys.executable, "-m", "phoenix", "--version"],
            capture_output=True, text=True, check=False, timeout=30)
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertIn(phoenix.__version__, result.stdout)

    def test_no_arguments_prints_help_and_succeeds(self) -> None:
        self.assertEqual(cli.main([]), 0)

    def test_unknown_flag_is_a_usage_error(self) -> None:
        with self.assertRaises(SystemExit) as caught:
            cli.main(["--no-such-flag"])
        self.assertEqual(caught.exception.code, 2)


if __name__ == "__main__":
    unittest.main()
