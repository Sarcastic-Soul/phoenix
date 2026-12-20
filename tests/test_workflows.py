"""Tests for workflow validation: every bad submission gets a clear error."""

import unittest

from phoenix import workflows

GOOD = {
    "id": "tx-1",
    "steps": ["debit", "credit", "notify"],
    "input": {"from": "acct-01", "to": "acct-02", "amount": 25},
}


def _with(**changes):
    submission = dict(GOOD)
    submission.update(changes)
    return submission


class ValidateTest(unittest.TestCase):

    def test_good_workflow_passes(self) -> None:
        workflow_id, steps, data = workflows.validate(GOOD)
        self.assertEqual(workflow_id, "tx-1")
        self.assertEqual(steps, ["debit", "credit", "notify"])
        self.assertEqual(data["amount"], 25)

    def test_notify_alone_moves_no_money_and_is_allowed(self) -> None:
        _, steps, _ = workflows.validate(_with(steps=["notify"]))
        self.assertEqual(steps, ["notify"])

    def test_missing_id_gets_a_generated_one(self) -> None:
        submission = dict(GOOD)
        del submission["id"]
        workflow_id, _, _ = workflows.validate(submission)
        self.assertTrue(workflow_id.startswith("wf-"))

    def test_bad_submissions_are_rejected_with_a_reason(self) -> None:
        cases = {
            "not an object": ["debit"],
            "unknown field": _with(extra=1),
            "bad id": _with(id="has spaces"),
            "id too long": _with(id="x" * 65),
            "steps missing": {"input": GOOD["input"]},
            "steps empty": _with(steps=[]),
            "steps not a list": _with(steps="debit"),
            "unknown step": _with(steps=["debit", "launch_rocket"]),
            "duplicate step": _with(steps=["debit", "debit"]),
            "too many steps": _with(steps=["debit"] * 21),
            "input not an object": _with(input=[1, 2]),
            "input missing field": _with(input={"from": "acct-01"}),
            "unknown account": _with(input={"from": "acct-99",
                                            "to": "acct-02", "amount": 1}),
            "same account": _with(input={"from": "acct-01",
                                         "to": "acct-01", "amount": 1}),
            "zero amount": _with(input={"from": "acct-01",
                                        "to": "acct-02", "amount": 0}),
            "huge amount": _with(input={"from": "acct-01",
                                        "to": "acct-02", "amount": 10**9}),
            "float amount": _with(input={"from": "acct-01",
                                         "to": "acct-02", "amount": 2.5}),
            "bool amount": _with(input={"from": "acct-01",
                                        "to": "acct-02", "amount": True}),
            "id with newline": _with(id="tx-1\n"),
            "account as list": _with(input={"from": ["acct-01"],
                                            "to": "acct-02", "amount": 1}),
            "unknown input field": _with(input={"from": "acct-01",
                                                "to": "acct-02", "amount": 1,
                                                "memo": [[[]]]}),
            "lone debit": _with(steps=["debit"]),
            "lone credit": _with(steps=["credit", "notify"]),
            "credit before debit": _with(steps=["credit", "debit"]),
        }
        for name, submission in cases.items():
            with self.subTest(name):
                with self.assertRaises(workflows.InvalidWorkflow) as caught:
                    workflows.validate(submission)
                self.assertTrue(str(caught.exception))


class BuildOpTest(unittest.TestCase):

    def test_transfer_steps_move_the_same_amount(self) -> None:
        data = GOOD["input"]
        debit = workflows.build_op("debit", data)
        credit = workflows.build_op("credit", data)
        self.assertEqual(debit["amount"], credit["amount"])
        self.assertEqual(debit["account"], "acct-01")
        self.assertEqual(credit["account"], "acct-02")

    def test_idempotency_key_is_stable_per_step(self) -> None:
        self.assertEqual(workflows.idempotency_key("tx-1", 2), "tx-1/2")


if __name__ == "__main__":
    unittest.main()
