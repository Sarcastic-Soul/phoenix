"""End-to-end tests: real processes, real crashes, real audit.

Each test runs `python -m phoenix demo --exit` in a temporary directory and
checks the exit code. They are slower than the unit tests (seconds, not
milliseconds) because workers really die and leases really expire.
"""

import unittest

from tests import support


def _demo(*extra_args: str) -> support.Run:
    return support.run_phoenix("demo", "--exit", *extra_args)


class EndToEndTest(unittest.TestCase):

    def test_clean_run_passes_every_invariant(self) -> None:
        result = _demo("--workflows", "5", "--seed", "1")
        self.assertEqual(result.returncode, 0, result.output)
        self.assertIn("PASS  every balance is right", result.stdout)
        self.assertIn("PASS  money conserved", result.stdout)

    def test_paced_demo_accounts_for_every_transfer(self) -> None:
        # The interactive demo spreads its transfers out so a judge can
        # kill things mid-run; every one must still be accounted for.
        result = _demo("--workflows", "6", "--over", "2", "--seed", "3")
        self.assertEqual(result.returncode, 0, result.output)
        self.assertIn("kill coordinator", result.output)
        self.assertIn("PASS  every submission accounted for", result.stdout)

    def test_crashing_and_stalling_workers_still_pass(self) -> None:
        result = _demo("--workflows", "10", "--seed", "2",
                       "--crash-after-effect", "0.2", "--stall", "0.2")
        self.assertEqual(result.returncode, 0, result.output)
        # Both faults really happened, so the PASS means something.
        self.assertIn("CRASH injected", result.output)
        self.assertIn("STALL injected", result.output)


if __name__ == "__main__":
    unittest.main()
