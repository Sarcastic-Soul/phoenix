"""Tests for the chaos verifier.

The kill schedule is pure, so it is tested directly. The full run is tested
end to end, once safe (must PASS) and once unsafe (must FAIL), because a
verifier that never fails proves nothing.
"""

import unittest
from typing import Any, Dict, List
from unittest import mock

from phoenix import chaos
from tests import support

_WORKERS = ["worker-1", "worker-2", "worker-3"]


class KillScheduleTest(unittest.TestCase):

    def test_same_seed_gives_same_schedule(self) -> None:
        self.assertEqual(chaos.kill_schedule(7, 60, 2.0, _WORKERS),
                         chaos.kill_schedule(7, 60, 2.0, _WORKERS))

    def test_different_seeds_give_different_schedules(self) -> None:
        self.assertNotEqual(chaos.kill_schedule(7, 60, 2.0, _WORKERS),
                            chaos.kill_schedule(8, 60, 2.0, _WORKERS))

    def test_kills_stay_inside_the_window_in_time_order(self) -> None:
        schedule = chaos.kill_schedule(3, 30, 1.0, _WORKERS)
        moments = [moment for moment, _ in schedule]
        self.assertEqual(moments, sorted(moments))
        self.assertTrue(all(0 < moment < 30 for moment in moments))

    def test_targets_are_real_processes(self) -> None:
        schedule = chaos.kill_schedule(5, 300, 1.0, _WORKERS)
        targets = {target for _, target in schedule}
        self.assertTrue(targets <= set(_WORKERS) | {"coordinator", "ledger"})
        # Over 300 seconds every kind of target should come up.
        self.assertIn("coordinator", targets)
        self.assertIn("ledger", targets)

    def test_window_shorter_than_first_gap_has_no_kills(self) -> None:
        self.assertEqual(chaos.kill_schedule(1, 0.1, 10.0, _WORKERS), [])


class _FakeSystem:
    coordinator_url = "http://coordinator"
    ledger_url = "http://ledger"


def _healthy_replies(url: str) -> Any:
    """What a settled system with one finished transfer answers."""
    if url.endswith("/state"):
        return {"counts": {"RUNNING": 0, "COMPLETED": 1, "FAILED": 0},
                "event_totals": {}}
    if url.endswith("/export"):
        return [{"id": "t1", "status": "COMPLETED",
                 "input": {"from": "acct-00", "to": "acct-01", "amount": 5},
                 "done_steps": [{"idx": 0, "name": "debit"},
                                {"idx": 1, "name": "credit"}]}]
    return {"applied_more_than_once": [], "applied_key_list": ["t1/0", "t1/1"],
            "balances": {"acct-00": 995, "acct-01": 1005},
            "starting_balances": {"acct-00": 1000, "acct-01": 1000},
            "total_balance": 2000, "expected_total": 2000,
            "attempts": {"applied": 2, "deduped": 0, "stale": 0}}


class ChaosReportTest(unittest.TestCase):
    """The verifier's own checks, on canned replies (no processes)."""

    def _report(self, accepted: int, rejected: List[str]) -> Dict[str, Any]:
        # pylint: disable-next=protected-access
        submitter = chaos._Submitter("http://coordinator")
        submitter.accepted, submitter.rejected = accepted, rejected
        with mock.patch.object(chaos, "_fetch",
                               lambda _system, url: _healthy_replies(url)):
            return chaos._build_report(  # pylint: disable=protected-access
                chaos.Config("unused"), _FakeSystem(), [],
                {"worker": 1, "coordinator": 0, "ledger": 0}, submitter,
                settled_in=1.0)

    def _failed(self, report: Dict[str, Any]) -> List[str]:
        return [r["name"] for r in report["invariants"] if not r["ok"]]

    def test_healthy_run_passes(self) -> None:
        report = self._report(accepted=1, rejected=[])
        self.assertTrue(report["passed"], self._failed(report))

    def test_lost_submission_fails_the_run(self) -> None:
        report = self._report(accepted=2, rejected=[])
        self.assertFalse(report["passed"])
        self.assertEqual(self._failed(report),
                         ["every submission accounted for"])

    def test_rejected_workload_fails_the_run(self) -> None:
        report = self._report(accepted=1, rejected=["t2: 400 bad"])
        self.assertFalse(report["passed"])
        self.assertEqual(self._failed(report), ["no submission rejected"])

    def test_run_that_never_settled_fails(self) -> None:
        # pylint: disable-next=protected-access
        submitter = chaos._Submitter("http://coordinator")
        submitter.accepted = 1
        with mock.patch.object(chaos, "_fetch",
                               lambda _system, url: _healthy_replies(url)):
            report = chaos._build_report(  # pylint: disable=protected-access
                chaos.Config("unused"), _FakeSystem(), [],
                {"worker": 0, "coordinator": 0, "ledger": 0}, submitter,
                settled_in=None)
        self.assertFalse(report["passed"])


def _chaos(*extra_args: str) -> support.Run:
    return support.run_phoenix("chaos", "--duration", "8", "--kill-every",
                               "1", "--rate", "2", *extra_args, timeout=300)


class ChaosRunTest(unittest.TestCase):

    def test_safe_run_passes(self) -> None:
        result = _chaos("--seed", "4")
        self.assertEqual(result.returncode, 0, result.output)
        self.assertIn("PASS  no effect applied twice", result.stdout)
        report = result.chaos_report
        self.assertIsNotNone(report)
        # The seed is chosen so that every kind of process gets killed.
        for target in ("worker", "coordinator", "ledger"):
            self.assertGreater(report["kills"][target], 0, target)
        self.assertGreater(report["workflows_submitted"], 0)
        self.assertEqual(report["workflows_rejected"], [])
        self.assertTrue(report["passed"])

    def test_unsafe_run_is_caught(self) -> None:
        # A high crash-after-effect rate makes duplicates certain in
        # practice: 16 workflows are 48 steps, and at 50% "no crash at
        # all" is about a 1-in-280-trillion event. The deterministic
        # version of this check is in test_crash_points.
        result = _chaos("--seed", "4", "--unsafe",
                        "--crash-after-effect", "0.5")
        self.assertEqual(result.returncode, support.EXIT_INVARIANT_FAILED,
                         result.output)
        self.assertIn("FAIL  no effect applied twice", result.stdout)
        self.assertIn("repeat these faults with", result.stdout)
        self.assertIsNotNone(result.chaos_report["settled_in_seconds"],
                             "must fail on the audit, not on a timeout")


if __name__ == "__main__":
    unittest.main()
