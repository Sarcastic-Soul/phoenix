"""Tests for the audit: each invariant must fail on its own kind of damage.

An audit that always says PASS proves nothing, so every check is shown a
healthy system first and then a broken one.
"""

import copy
import unittest
from typing import Any, Dict, List

from phoenix import audit

START = {"acct-00": 1000, "acct-01": 1000}


def _healthy() -> Dict[str, Any]:
    """One finished transfer of 5 from acct-00 to acct-01."""
    export = [{"id": "t1", "status": "COMPLETED",
               "input": {"from": "acct-00", "to": "acct-01", "amount": 5},
               "done_steps": [{"idx": 0, "name": "debit"},
                              {"idx": 1, "name": "credit"}]}]
    state = {"counts": {"RUNNING": 0, "COMPLETED": 1, "FAILED": 0}}
    ledger = {"applied_more_than_once": [],
              "applied_key_list": ["t1/0", "t1/1"],
              "balances": {"acct-00": 995, "acct-01": 1005},
              "starting_balances": dict(START),
              "total_balance": 2000, "expected_total": 2000,
              "statuses": {"t1": 1}}
    return {"state": state, "ledger_audit": ledger, "export": export}


def _failed(results: List[audit.Result]) -> List[str]:
    return [r.name for r in results if not r.ok]


class AuditTest(unittest.TestCase):

    def test_healthy_system_passes_every_check(self) -> None:
        self.assertEqual(_failed(audit.check(**_healthy())), [])

    def test_empty_system_fails_because_nothing_was_checked(self) -> None:
        empty = _healthy()
        empty["state"]["counts"]["COMPLETED"] = 0
        empty["export"] = []
        empty["ledger_audit"].update(
            applied_key_list=[], balances=dict(START))
        self.assertEqual(_failed(audit.check(**empty)),
                         ["workflows were checked"])

    def test_lost_submission_fails(self) -> None:
        results = audit.check(**_healthy(), expected_workflows=2)
        self.assertEqual(_failed(results), ["every submission accounted for"])

    def test_running_or_failed_workflow_fails(self) -> None:
        for status in ("RUNNING", "FAILED"):
            with self.subTest(status):
                data = _healthy()
                data["state"]["counts"][status] = 1
                self.assertIn("all workflows completed",
                              _failed(audit.check(**data)))

    def test_duplicate_effect_fails(self) -> None:
        data = _healthy()
        data["ledger_audit"]["applied_more_than_once"] = [
            {"key": "t1/0", "times": 2}]
        self.assertIn("no effect applied twice", _failed(audit.check(**data)))

    def test_missing_effect_fails_even_when_money_adds_up(self) -> None:
        # The credit's effect is missing, and an unrelated extra key hides
        # it from a count-only check. Comparing key sets catches it.
        data = _healthy()
        data["ledger_audit"]["applied_key_list"] = ["t1/0", "ghost/0"]
        self.assertIn("effects match finished steps",
                      _failed(audit.check(**data)))

    def test_wrong_balance_fails_even_when_total_is_right(self) -> None:
        # Money moved the wrong way: the total is fine, the accounts are not.
        data = _healthy()
        data["ledger_audit"]["balances"] = {"acct-00": 1005, "acct-01": 995}
        self.assertEqual(_failed(audit.check(**data)),
                         ["every balance is right"])

    def test_money_created_fails(self) -> None:
        data = _healthy()
        data["ledger_audit"]["total_balance"] = 2005
        self.assertIn("money conserved", _failed(audit.check(**data)))

    def test_status_that_went_backwards_fails(self) -> None:
        # A frozen worker's late "step 0 done" overwrote "step 1 done".
        data = _healthy()
        data["ledger_audit"]["statuses"] = {"t1": 0}
        self.assertEqual(_failed(audit.check(**data)),
                         ["every status is current"])

    def test_missing_status_fails(self) -> None:
        data = _healthy()
        data["ledger_audit"]["statuses"] = {}
        self.assertEqual(_failed(audit.check(**data)),
                         ["every status is current"])

    def test_skip_unquiet_keeps_the_always_true_checks(self) -> None:
        data = _healthy()
        data["ledger_audit"]["total_balance"] = 1995
        results = audit.skip_unquiet(audit.check(**data), running=1)
        self.assertEqual(_failed(results), [])
        table = audit.format_table(results)
        self.assertIn("SKIP  money conserved", table)
        self.assertIn("PASS  no effect applied twice", table)

    def test_checks_do_not_change_their_inputs(self) -> None:
        data = _healthy()
        before = copy.deepcopy(data)
        audit.check(**data)
        self.assertEqual(data, before)

    def test_table_has_one_line_per_check(self) -> None:
        results = audit.check(**_healthy())
        table = audit.format_table(results)
        self.assertEqual(len(table.splitlines()), len(results))
        self.assertTrue(all(line.strip().startswith("PASS")
                            for line in table.splitlines()))


if __name__ == "__main__":
    unittest.main()
