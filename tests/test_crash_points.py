"""Crash-point matrix: kill a worker at each exact failure window.

For every step of a transfer, and for both sides of its side effect, every
worker dies the first time it reaches that point. The step is then redone by
a restarted worker. Each run must still pass every invariant.

* "before": the worker dies before calling the ledger. The redo is the
  first real attempt, so nothing needs deduplicating.
* "after": the worker dies after the ledger applied the change but before
  the coordinator heard about it. The redo must be caught by the ledger's
  idempotency check, or the money moves twice.

The same "after" crash with the ledger in --unsafe mode must FAIL the audit,
every time: that shows the audit can see the damage the checks prevent.
"""

import unittest

from tests import support

_STEPS = ("debit", "credit", "notify")


def _demo(*extra_args: str) -> support.Run:
    return support.run_phoenix("demo", "--exit", "--workflows", "2",
                               "--seed", "9", *extra_args)


class CrashPointTest(unittest.TestCase):

    def test_every_crash_point_still_passes(self) -> None:
        for step in _STEPS:
            for when in ("before", "after"):
                with self.subTest(crash_at=f"{step}:{when}"):
                    result = _demo("--crash-at", f"{step}:{when}")
                    self.assertEqual(result.returncode, 0, result.output)
                    self.assertIn("CRASH", result.output)
                    if when == "after":
                        # The redo reached the ledger and was deduplicated.
                        self.assertNotIn(" 0 deduped", result.output)

    def test_unsafe_ledger_fails_the_audit_at_the_same_point(self) -> None:
        # Deterministic: every debit's first attempt dies after moving the
        # money, the redo moves it again, and the audit must say so.
        result = _demo("--crash-at", "debit:after", "--unsafe")
        self.assertEqual(result.returncode, support.EXIT_INVARIANT_FAILED,
                         result.output)
        # Three independent checks see it: duplicate keys, wrong account
        # balances (worked out from the coordinator's records), and the
        # total. The set of keys still matches, since a duplicate reuses
        # its key.
        for check in ("no effect applied twice", "every balance is right",
                      "money conserved"):
            self.assertIn(f"FAIL  {check}", result.stdout)
        self.assertIn("PASS  effects match finished steps", result.stdout)
        self.assertFalse(support.has_traceback(result.output))

    def test_bad_crash_point_is_a_usage_error(self) -> None:
        result = support.run_phoenix("demo", "--crash-at", "debit",
                                     timeout=30)
        self.assertEqual(result.returncode, 2)
        self.assertIn("STEP:before or STEP:after", result.stderr)


if __name__ == "__main__":
    unittest.main()
