"""Tests for the coordinator's durable store.

Time is passed in by hand, so lease expiry is tested exactly, without
sleeping.
"""

import os
import tempfile
import unittest

from phoenix import store as store_lib

LEASE = 5.0


class StoreTestCase(unittest.TestCase):
    """Base class: a fresh on-disk store per test."""

    def setUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory()
        self.path = os.path.join(self._tmp.name, "coordinator.db")
        self.store = store_lib.Store(self.path)

    def tearDown(self) -> None:
        self.store.close()
        self._tmp.cleanup()

    def submit(self, workflow_id: str = "wf-1",
               steps: tuple = ("a", "b")) -> None:
        self.store.submit(workflow_id, list(steps), {"n": 1}, now=0.0)


class SubmitTest(StoreTestCase):

    def test_resubmitting_same_workflow_is_a_no_op(self) -> None:
        self.assertTrue(self.store.submit("wf-1", ["a"], {"n": 1}, now=0.0))
        self.assertFalse(self.store.submit("wf-1", ["a"], {"n": 1}, now=1.0))
        self.assertEqual(self.store.counts()[store_lib.RUNNING], 1)

    def test_reusing_id_with_different_input_is_a_conflict(self) -> None:
        self.store.submit("wf-1", ["a"], {"n": 1}, now=0.0)
        with self.assertRaises(store_lib.ConflictError):
            self.store.submit("wf-1", ["a"], {"n": 2}, now=1.0)


class ClaimTest(StoreTestCase):

    def test_nothing_to_claim_returns_none(self) -> None:
        self.assertIsNone(self.store.claim("w1", LEASE, now=0.0))

    def test_a_leased_step_cannot_be_claimed_twice(self) -> None:
        self.submit()
        self.assertIsNotNone(self.store.claim("w1", LEASE, now=0.0))
        self.assertIsNone(self.store.claim("w2", LEASE, now=1.0))

    def test_steps_run_in_order(self) -> None:
        self.submit(steps=("first", "second"))
        task = self.store.claim("w1", LEASE, now=0.0)
        self.assertEqual(task["step"], "first")
        self.store.complete("wf-1", 0, task["fence"], {"ok": 1}, now=1.0)
        task = self.store.claim("w1", LEASE, now=1.0)
        self.assertEqual(task["step"], "second")
        self.assertEqual(task["previous"], {"first": {"ok": 1}})

    def test_expired_lease_is_taken_over_with_a_bigger_token(self) -> None:
        self.submit()
        first = self.store.claim("w1", LEASE, now=0.0)
        second = self.store.claim("w2", LEASE, now=LEASE + 0.1)
        self.assertIsNotNone(second)
        self.assertEqual(second["idx"], first["idx"])
        self.assertGreater(second["fence"], first["fence"])

    def test_fencing_tokens_only_go_up_across_reopen(self) -> None:
        self.submit("wf-1")
        first = self.store.claim("w1", LEASE, now=0.0)
        self.store.close()
        self.store = store_lib.Store(self.path)
        self.submit("wf-2")
        second = self.store.claim("w1", LEASE, now=0.0)
        self.assertGreater(second["fence"], first["fence"])


class CompleteTest(StoreTestCase):

    def test_completing_last_step_completes_workflow(self) -> None:
        self.submit(steps=("only",))
        task = self.store.claim("w1", LEASE, now=0.0)
        outcome = self.store.complete("wf-1", 0, task["fence"], 1, now=1.0)
        self.assertEqual(outcome, store_lib.ACCEPTED)
        self.assertEqual(self.store.counts()[store_lib.COMPLETED], 1)

    def test_stale_completion_after_takeover_is_rejected(self) -> None:
        self.submit()
        zombie = self.store.claim("w1", LEASE, now=0.0)
        fresh = self.store.claim("w2", LEASE, now=LEASE + 1)
        self.assertEqual(
            self.store.complete("wf-1", 0, zombie["fence"], "old", now=7.0),
            store_lib.STALE)
        self.assertEqual(
            self.store.complete("wf-1", 0, fresh["fence"], "new", now=8.0),
            store_lib.ACCEPTED)
        nxt = self.store.claim("w2", LEASE, now=9.0)
        self.assertEqual(nxt["previous"], {"a": "new"})

    def test_late_completion_is_accepted_if_nobody_took_over(self) -> None:
        self.submit()
        task = self.store.claim("w1", LEASE, now=0.0)
        self.assertEqual(
            self.store.complete("wf-1", 0, task["fence"], 1, now=LEASE * 3),
            store_lib.ACCEPTED)

    def test_repeating_an_accepted_completion_changes_nothing(self) -> None:
        self.submit(steps=("only",))
        task = self.store.claim("w1", LEASE, now=0.0)
        self.store.complete("wf-1", 0, task["fence"], 1, now=1.0)
        self.assertEqual(
            self.store.complete("wf-1", 0, task["fence"], 1, now=2.0),
            store_lib.ACCEPTED)
        self.assertEqual(self.store.counts()[store_lib.COMPLETED], 1)

    def test_completion_for_unknown_step_is_stale(self) -> None:
        self.assertEqual(
            self.store.complete("nope", 0, 1, None, now=0.0), store_lib.STALE)


    def test_repeated_completion_records_one_step_done_event(self) -> None:
        self.submit()
        task = self.store.claim("w1", LEASE, now=0.0)
        for moment in (1.0, 2.0, 3.0):
            self.store.complete("wf-1", 0, task["fence"], 1, now=moment)
        totals = self.store.snapshot()["event_totals"]
        self.assertEqual(totals["step_done"], 1)
        nxt = self.store.claim("w1", LEASE, now=4.0)
        self.assertEqual(nxt["idx"], 1)  # Moved on exactly one step.

    def test_token_zero_never_completes_a_step(self) -> None:
        self.submit()
        self.assertEqual(self.store.complete("wf-1", 0, 0, 1, now=0.0),
                         store_lib.STALE)


class ExportTest(StoreTestCase):

    def test_export_lists_inputs_and_finished_steps(self) -> None:
        self.submit()
        task = self.store.claim("w1", LEASE, now=0.0)
        self.store.complete("wf-1", 0, task["fence"], 1, now=1.0)
        self.assertEqual(self.store.export(), [{
            "id": "wf-1", "status": store_lib.RUNNING, "input": {"n": 1},
            "done_steps": [{"idx": 0, "name": "a"}]}])


class HeartbeatTest(StoreTestCase):

    def test_heartbeat_keeps_lease_alive(self) -> None:
        self.submit()
        task = self.store.claim("w1", LEASE, now=0.0)
        self.assertTrue(
            self.store.heartbeat("wf-1", 0, task["fence"], LEASE, now=4.0))
        self.assertIsNone(self.store.claim("w2", LEASE, now=LEASE + 1))

    def test_heartbeat_with_old_token_fails(self) -> None:
        self.submit()
        old = self.store.claim("w1", LEASE, now=0.0)
        self.store.claim("w2", LEASE, now=LEASE + 1)
        self.assertFalse(
            self.store.heartbeat("wf-1", 0, old["fence"], LEASE, now=7.0))


class FailTest(StoreTestCase):

    def test_failure_retries_after_delay(self) -> None:
        self.submit()
        task = self.store.claim("w1", LEASE, now=0.0)
        self.store.fail("wf-1", 0, task["fence"], "boom", retry_delay=2.0,
                        now=1.0)
        self.assertIsNone(self.store.claim("w1", LEASE, now=2.0))
        self.assertIsNotNone(self.store.claim("w1", LEASE, now=3.5))

    def test_too_many_failures_fail_the_workflow(self) -> None:
        self.submit()
        for attempt in range(store_lib.MAX_HANDLER_FAILURES):
            task = self.store.claim("w1", LEASE, now=float(attempt))
            self.store.fail("wf-1", 0, task["fence"], "boom", 0.0,
                            now=float(attempt))
        self.assertEqual(self.store.counts()[store_lib.FAILED], 1)
        self.assertIsNone(self.store.claim("w1", LEASE, now=100.0))


    def test_failure_with_wrong_token_is_stale_and_not_counted(self) -> None:
        self.submit()
        task = self.store.claim("w1", LEASE, now=0.0)
        for fence in (0, task["fence"] + 1):
            self.assertEqual(
                self.store.fail("wf-1", 0, fence, "forged", 0.0, now=1.0),
                store_lib.STALE)
        # The real lease is untouched: nobody else can claim the step.
        self.assertIsNone(self.store.claim("w2", LEASE, now=2.0))

    def test_repeated_failure_report_counts_once(self) -> None:
        self.submit()
        task = self.store.claim("w1", LEASE, now=0.0)
        for _ in range(store_lib.MAX_HANDLER_FAILURES + 1):
            self.store.fail("wf-1", 0, task["fence"], "boom", 0.0, now=1.0)
        # Only the first report counted, so the workflow is not FAILED.
        self.assertEqual(self.store.counts()[store_lib.FAILED], 0)
        self.assertEqual(
            self.store.snapshot()["event_totals"]["step_error"], 1)


class RecoverTest(StoreTestCase):

    def test_recover_requeues_only_expired_leases(self) -> None:
        self.submit("wf-1")
        self.submit("wf-2")
        self.store.claim("w1", LEASE, now=0.0)  # expires at 5.0
        self.store.claim("w2", LEASE, now=1.0)  # expires at 6.0
        counts = self.store.recover(now=LEASE + 0.5)
        self.assertEqual(counts, {"in_flight": 2, "requeued": 1})

    def test_requeued_step_keeps_token_so_original_worker_can_finish(
            self) -> None:
        self.submit(steps=("only",))
        task = self.store.claim("w1", LEASE, now=0.0)
        self.store.recover(now=LEASE + 1)
        self.assertEqual(
            self.store.complete("wf-1", 0, task["fence"], 1, now=LEASE + 2),
            store_lib.ACCEPTED)


if __name__ == "__main__":
    unittest.main()
