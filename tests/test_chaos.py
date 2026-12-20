"""Tests for the chaos verifier.

The kill schedule is pure, so it is tested directly. The full run is tested
end to end, once safe (must PASS) and once unsafe (must FAIL), because a
verifier that never fails proves nothing.
"""

import unittest
from typing import Any, Dict, List, Optional

from phoenix import audit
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
            "statuses": {"t1": 1},
            "status_writes": {"applied": 2, "stale": 0},
            "attempts": {"applied": 2, "deduped": 0, "stale": 0}}


class ChaosReportTest(unittest.TestCase):
    """The verifier's own checks, on canned replies (no processes)."""

    def _report(self, accepted: int, rejected: List[str],
                settled_in: Optional[float] = 1.0,
                **ledger_changes: Any) -> Dict[str, Any]:
        submitter = chaos.Submitter("http://coordinator")
        submitter.accepted, submitter.rejected = accepted, rejected

        snapshot = chaos.Snapshot(
            state=_healthy_replies("/state"),
            export=_healthy_replies("/export"),
            ledger_audit={**_healthy_replies("/audit"), **ledger_changes})
        if settled_in is None:
            snapshot.state["counts"]["RUNNING"] = 1
        report = chaos.build_report(
            chaos.Config("unused"), snapshot, [],
            {"worker": 1, "coordinator": 0, "ledger": 0}, submitter,
            settled_in=settled_in)
        report["report_path"] = "unused"
        return report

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

    def test_healthy_run_verdict_is_pass(self) -> None:
        report = self._report(accepted=1, rejected=[])
        self.assertEqual(report["verdict"], chaos.PASS)

    def test_run_that_never_settled_is_unsettled_not_failed(self) -> None:
        # Half-done transfers make money look missing; that is liveness,
        # not safety, so it must not read as FAIL.
        # Fake state: one finished workflow plus one still running.
        report = self._report(accepted=2, rejected=[], settled_in=None,
                              total_balance=1995)
        self.assertFalse(report["passed"])
        self.assertEqual(report["verdict"], chaos.UNSETTLED)
        skipped = {r["name"] for r in report["invariants"] if r["skipped"]}
        self.assertEqual(skipped, set(audit.NEEDS_QUIET))
        self.assertIn("UNSETTLED", chaos.format_report(report))
        self.assertIn("1 still running", chaos.format_report(report))

    def test_unsettled_run_with_a_duplicate_is_still_a_failure(self) -> None:
        # "No effect applied twice" holds at every moment, so it is judged
        # even while work is in flight.
        report = self._report(
            accepted=2, rejected=[], settled_in=None,
            applied_more_than_once=[{"key": "t1/0", "times": 2}])
        self.assertEqual(report["verdict"], chaos.FAIL)
        self.assertEqual(self._failed(report), ["no effect applied twice"])


class ChaosRunTest(unittest.TestCase):
    """Three real chaos runs, side by side, once, in setUpClass."""

    runs: Dict[str, support.Run] = {}

    @classmethod
    def setUpClass(cls) -> None:
        window = ("--duration", "8", "--kill-every", "1", "--rate", "2")
        cls.runs = support.run_parallel({
            "safe": ("chaos", *window, "--seed", "4"),
            # A high crash-after-effect rate makes duplicates certain in
            # practice: 16 workflows are 48 steps, and at 30% "no crash
            # at all" is about a 1-in-30-million event. Stalls are off:
            # this run is about duplicates. The deterministic version of
            # this check is in test_crash_points.
            "unsafe": ("chaos", *window, "--seed", "4", "--unsafe",
                       "--crash-after-effect", "0.3", "--stall", "0"),
            # 20 transfers cannot finish in a quarter second.
            "unsettled": ("chaos", "--seed", "4", "--duration", "2",
                          "--rate", "10", "--stall", "0",
                          "--crash-after-effect", "0",
                          "--settle-timeout", "0.25"),
        })

    def test_safe_run_passes(self) -> None:
        result = self.runs["safe"]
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
        result = self.runs["unsafe"]
        self.assertEqual(result.returncode, support.EXIT_INVARIANT_FAILED,
                         result.output)
        self.assertIn("FAIL  no effect applied twice", result.stdout)
        self.assertIn("repeat these faults with", result.stdout)
        self.assertIsNotNone(result.chaos_report["settled_in_seconds"],
                             "must fail on the audit, not on a timeout")

    def test_run_out_of_settle_time_is_unsettled(self) -> None:
        result = self.runs["unsettled"]
        self.assertEqual(result.returncode, support.EXIT_UNSETTLED,
                         result.output)
        self.assertIn("UNSETTLED", result.stdout)
        self.assertIn("SKIP  money conserved", result.stdout)
        self.assertIn("PASS  no effect applied twice", result.stdout)
        self.assertIn("--settle-timeout 0.25", result.stdout)


if __name__ == "__main__":
    unittest.main()
