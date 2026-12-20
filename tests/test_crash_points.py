"""Exact failure windows, and what each of the ledger's two guards is for.

Crash matrix: for every step of a transfer, and for both sides of its side
effect, every worker dies the first time it reaches that point. The step is
redone by a restarted worker, and every run must still pass the audit.

* "before": the worker dies before calling the ledger. The redo is the
  first real attempt, so nothing needs deduplicating.
* "after": the worker dies after the ledger applied the change but before
  the coordinator heard about it. The redo must be caught by the ledger's
  idempotency check, or the money moves twice.

Guard grid: each of the ledger's guards is switched off in turn, against
the fault it exists for and the fault it does not. Each guard must be the
only thing standing between one fault and a failed audit:

                      crash after debit      worker frozen on debit
    safe              PASS                   PASS
    dedup off         FAIL (money twice)     PASS
    fencing off       PASS                   FAIL (status goes back)

The demos run in parallel threads, since each mostly waits on leases.
"""

import concurrent.futures
import unittest
from typing import Dict, Tuple

from tests import support

_STEPS = ("debit", "credit", "notify")
_CRASH = ("--crash-at", "debit:after")
# More workers than transfers, so someone is free to take over a step
# while its first worker is frozen.
_FREEZE = ("--stall-at", "debit", "--workers", "4")


def _demo(*extra_args: str) -> support.Run:
    return support.run_phoenix("demo", "--exit", "--workflows", "2",
                               "--seed", "9", *extra_args)


def _demo_all(cases: Dict[str, Tuple[str, ...]]) -> Dict[str, support.Run]:
    """Runs one demo per case, all at once."""
    with concurrent.futures.ThreadPoolExecutor(len(cases)) as pool:
        futures = {name: pool.submit(_demo, *args)
                   for name, args in cases.items()}
        return {name: future.result() for name, future in futures.items()}


def _failed_checks(run: support.Run) -> set:
    # Audit table rows look like "  FAIL  money conserved      detail".
    return {line[len("  FAIL  "):].split("  ")[0]
            for line in run.stdout.splitlines()
            if line.startswith("  FAIL  ")}


class CrashPointTest(unittest.TestCase):

    def test_every_crash_point_still_passes(self) -> None:
        cases = {f"{step}:{when}": ("--crash-at", f"{step}:{when}")
                 for step in _STEPS for when in ("before", "after")}
        for name, result in _demo_all(cases).items():
            with self.subTest(crash_at=name):
                self.assertEqual(result.returncode, 0, result.output)
                self.assertIn("CRASH", result.output)
                if name.endswith(":after"):
                    # The redo reached the ledger and was deduplicated.
                    self.assertNotIn(" 0 duplicates caught", result.output)

    def test_each_guard_stops_the_fault_only_it_can_stop(self) -> None:
        results = _demo_all({
            "safe, crash": _CRASH,
            "safe, freeze": _FREEZE,
            "dedup off, crash": ("--unsafe", "dedup", *_CRASH),
            "dedup off, freeze": ("--unsafe", "dedup", *_FREEZE),
            "fencing off, crash": ("--unsafe", "fencing", *_CRASH),
            "fencing off, freeze": ("--unsafe", "fencing", *_FREEZE),
        })
        money = {"no effect applied twice", "every balance is right",
                 "money conserved"}
        expected = {
            "safe, crash": set(),
            "safe, freeze": set(),
            "dedup off, crash": money,
            "dedup off, freeze": set(),
            "fencing off, crash": set(),
            "fencing off, freeze": {"every status is current"},
        }
        for name, result in results.items():
            with self.subTest(name):
                self.assertEqual(_failed_checks(result), expected[name],
                                 result.output)
                code = support.EXIT_INVARIANT_FAILED if expected[name] else 0
                self.assertEqual(result.returncode, code, result.output)
                self.assertFalse(support.has_traceback(result.output))
        # The freeze really produced zombies, and fencing stopped them.
        self.assertNotIn(" 0 zombie writes fenced off",
                         results["safe, freeze"].stdout)

    def test_bad_crash_point_is_a_usage_error(self) -> None:
        result = support.run_phoenix("demo", "--crash-at", "debit",
                                     timeout=30)
        self.assertEqual(result.returncode, 2)
        self.assertIn("STEP:before or STEP:after", result.stderr)


if __name__ == "__main__":
    unittest.main()
