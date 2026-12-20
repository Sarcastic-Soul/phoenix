"""Tests for the side-effect ledger's fencing and duplicate checks."""

import os
import tempfile
import unittest

from phoenix import ledger as ledger_lib

DEBIT = {"type": "debit", "account": "acct-01", "amount": 5}


class LedgerTestCase(unittest.TestCase):

    def setUp(self) -> None:
        tmp = tempfile.TemporaryDirectory()
        # Cleanups run last-in, first-out: registering this first means the
        # folder is removed after every ledger is closed. Windows cannot
        # delete a database file that is still open.
        self.addCleanup(tmp.cleanup)
        self.path = os.path.join(tmp.name, "ledger.db")

    def open(self, safe: bool = True,
             **guards: bool) -> ledger_lib.Ledger:
        ledger = ledger_lib.Ledger(self.path, safe=safe, **guards)
        self.addCleanup(ledger.close)
        return ledger


class SafeModeTest(LedgerTestCase):

    def test_first_apply_changes_balance(self) -> None:
        ledger = self.open()
        outcome, result = ledger.apply("wf-1/0", 1, DEBIT)
        self.assertEqual(outcome, ledger_lib.APPLIED)
        self.assertEqual(result["balance"], 995)

    def test_retry_with_same_key_is_deduped_and_returns_saved_result(
            self) -> None:
        ledger = self.open()
        _, first = ledger.apply("wf-1/0", 1, DEBIT)
        outcome, second = ledger.apply("wf-1/0", 2, DEBIT)
        self.assertEqual(outcome, ledger_lib.DEDUPED)
        self.assertEqual(second, first)
        self.assertEqual(ledger.audit()["applied_more_than_once"], [])

    def test_older_token_after_newer_one_is_rejected(self) -> None:
        ledger = self.open()
        ledger.apply("wf-1/0", 7, DEBIT)
        outcome, result = ledger.apply("wf-1/0", 3, DEBIT)
        self.assertEqual(outcome, ledger_lib.STALE)
        self.assertIsNone(result)

    def test_same_token_retry_is_deduped_not_fenced(self) -> None:
        # A worker whose reply was lost retries with the same token. That
        # is not a zombie, so it gets the saved result, not STALE.
        ledger = self.open()
        _, first = ledger.apply("wf-1/0", 5, DEBIT)
        self.assertEqual(ledger.apply("wf-1/0", 5, DEBIT),
                         (ledger_lib.DEDUPED, first))

    def test_audit_reports_balances_and_keys(self) -> None:
        ledger = self.open()
        ledger.apply("wf-1/0", 1, DEBIT)
        report = ledger.audit()
        self.assertEqual(report["applied_key_list"], ["wf-1/0"])
        self.assertEqual(report["balances"]["acct-01"], 995)
        self.assertEqual(report["starting_balances"]["acct-01"], 1000)

    def test_zombie_arriving_first_still_applies_once(self) -> None:
        # A stalled worker (token 3) reaches the ledger before its
        # replacement (token 4): the effect happens once, and the
        # replacement gets the saved result.
        ledger = self.open()
        self.assertEqual(ledger.apply("k", 3, DEBIT)[0], ledger_lib.APPLIED)
        self.assertEqual(ledger.apply("k", 4, DEBIT)[0], ledger_lib.DEDUPED)
        self.assertEqual(ledger.audit()["applied_keys"], 1)

    def test_attempts_are_counted_by_outcome(self) -> None:
        ledger = self.open()
        ledger.apply("k", 5, DEBIT)
        ledger.apply("k", 6, DEBIT)
        ledger.apply("k", 1, DEBIT)
        self.assertEqual(
            ledger.audit()["attempts"],
            {ledger_lib.APPLIED: 1, ledger_lib.DEDUPED: 1,
             ledger_lib.STALE: 1})

    def test_balanced_transfer_conserves_money(self) -> None:
        ledger = self.open()
        ledger.apply("t/0", 1, DEBIT)
        ledger.apply("t/1", 2, {"type": "credit", "account": "acct-02",
                                "amount": 5})
        audit = ledger.audit()
        self.assertEqual(audit["total_balance"], audit["expected_total"])

    def test_state_survives_reopen(self) -> None:
        self.open().apply("k", 1, DEBIT)
        self.assertEqual(self.open().apply("k", 2, DEBIT)[0],
                         ledger_lib.DEDUPED)


class UnsafeModeTest(LedgerTestCase):

    def test_unsafe_mode_applies_duplicates_and_audit_sees_them(self) -> None:
        ledger = self.open(safe=False)
        ledger.apply("wf-1/0", 1, DEBIT)
        ledger.apply("wf-1/0", 2, DEBIT)
        audit = ledger.audit()
        self.assertEqual(audit["applied_more_than_once"],
                         [{"key": "wf-1/0", "times": 2}])
        self.assertNotEqual(audit["total_balance"], audit["expected_total"])


class ValidationTest(LedgerTestCase):

    def test_bad_operations_are_refused_and_not_recorded(self) -> None:
        ledger = self.open()
        bad_ops = [
            None,
            [],
            {"type": "steal"},
            {"type": "debit", "account": "nobody", "amount": 1},
            {"type": "debit", "account": "acct-01", "amount": 0},
            {"type": "debit", "account": "acct-01", "amount": -3},
            {"type": "debit", "account": "acct-01", "amount": 1.5},
            {"type": "debit", "account": "acct-01", "amount": True},
            {"type": "debit", "account": "acct-01", "amount": "5"},
            {"type": "notify", "message": ""},
            {"type": "notify", "message": "x" * 501},
        ]
        for op in bad_ops:
            with self.subTest(op=op):
                with self.assertRaises(ledger_lib.InvalidOperation):
                    ledger.apply("k", 1, op)
        self.assertEqual(ledger.audit()["attempts"][ledger_lib.APPLIED], 0)


class GuardTest(LedgerTestCase):
    """Each guard can be turned off alone, and does only its own job."""

    def test_dedup_off_applies_a_same_token_retry_twice(self) -> None:
        ledger = self.open(dedup=False)
        ledger.apply("wf/0", 1, DEBIT)
        outcome, _ = ledger.apply("wf/0", 1, DEBIT)
        self.assertEqual(outcome, ledger_lib.APPLIED)
        self.assertEqual(ledger.audit()["balances"]["acct-01"], 990)

    def test_dedup_off_still_fences_old_tokens(self) -> None:
        ledger = self.open(dedup=False)
        ledger.apply("wf/0", 2, DEBIT)
        outcome, _ = ledger.apply("wf/0", 1, DEBIT)
        self.assertEqual(outcome, ledger_lib.STALE)

    def test_fencing_off_lets_old_token_through_dedup(self) -> None:
        # Dedup alone still stops the money moving twice...
        ledger = self.open(fencing=False)
        ledger.apply("wf/0", 2, DEBIT)
        outcome, _ = ledger.apply("wf/0", 1, DEBIT)
        self.assertEqual(outcome, ledger_lib.DEDUPED)
        self.assertEqual(ledger.audit()["balances"]["acct-01"], 995)

    def test_audit_reports_which_guards_are_on(self) -> None:
        audit = self.open(fencing=False).audit()
        self.assertEqual((audit["dedup"], audit["fencing"], audit["safe"]),
                         (True, False, False))


class StatusTest(LedgerTestCase):
    """The status register: a plain overwrite that only fencing protects."""

    def test_newer_status_overwrites_older(self) -> None:
        ledger = self.open()
        ledger.set_status("wf", 1, 0, "debit")
        self.assertEqual(ledger.set_status("wf", 2, 1, "credit"),
                         ledger_lib.APPLIED)
        self.assertEqual(ledger.audit()["statuses"], {"wf": 1})

    def test_same_status_twice_is_harmless(self) -> None:
        ledger = self.open()
        ledger.set_status("wf", 2, 1, "credit")
        self.assertEqual(ledger.set_status("wf", 2, 1, "credit"),
                         ledger_lib.APPLIED)
        self.assertEqual(ledger.audit()["statuses"], {"wf": 1})

    def test_fencing_refuses_a_late_old_status(self) -> None:
        ledger = self.open()
        ledger.set_status("wf", 2, 1, "credit")
        self.assertEqual(ledger.set_status("wf", 1, 0, "debit"),
                         ledger_lib.STALE)
        audit = ledger.audit()
        self.assertEqual(audit["statuses"], {"wf": 1})
        self.assertEqual(audit["status_writes"][ledger_lib.STALE], 1)

    def test_without_fencing_a_late_old_status_wins(self) -> None:
        # Dedup cannot help here: the write has no idempotency key.
        ledger = self.open(fencing=False)
        ledger.set_status("wf", 2, 1, "credit")
        ledger.set_status("wf", 1, 0, "debit")
        self.assertEqual(ledger.audit()["statuses"], {"wf": 0})


if __name__ == "__main__":
    unittest.main()
