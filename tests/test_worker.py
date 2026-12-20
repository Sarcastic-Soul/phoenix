"""Worker tests against a real coordinator and ledger, all in this process.

These pin down the two timing behaviours that the end-to-end tests only
see by chance:

* A heartbeat really keeps a lease: a slow step is not stolen.
* A stalled "zombie" worker is fenced off by the ledger after another
  worker took its step over, and it then drops the step.

The lease is shortened to about a second so the tests stay quick.
"""

import contextlib
import io
import os
import random
import tempfile
import threading
import time
import unittest
from typing import Any, Callable, Dict, List
from unittest import mock

from phoenix import audit
from phoenix import coordinator as coordinator_lib
from phoenix import httpkit
from phoenix import ledger as ledger_lib
from phoenix import ledger_server
from phoenix import store as store_lib
from phoenix import worker as worker_lib

TOKEN = "test-token"
ONE_STEP = {"id": "note-1", "steps": ["notify"],
            "input": {"from": "acct-01", "to": "acct-02", "amount": 5}}


class LiveSystemTestCase(unittest.TestCase):
    """A coordinator with a short lease, a ledger, and helper workers."""

    LEASE = 1.0

    def setUp(self) -> None:
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)  # Registered first, so it runs last.
        self.store = store_lib.Store(os.path.join(tmp.name, "c.db"))
        self.addCleanup(self.store.close)
        self.ledger = ledger_lib.Ledger(os.path.join(tmp.name, "l.db"))
        self.addCleanup(self.ledger.close)
        coordinator = coordinator_lib.Coordinator(
            self.store, lease_seconds=self.LEASE)
        urls = []
        for routes, protected in (
                (coordinator.routes(), coordinator_lib.WORKER_ROUTES),
                (ledger_server.routes(self.ledger),
                 ledger_server.WORKER_ROUTES)):
            server = httpkit.JsonServer(0, routes, token=TOKEN,
                                        protected=protected)
            threading.Thread(target=server.serve_forever,
                             kwargs={"poll_interval": 0.05},
                             daemon=True).start()
            self.addCleanup(server.server_close)
            self.addCleanup(server.shutdown)
            urls.append(f"http://127.0.0.1:{server.server_address[1]}")
        self.coordinator_url, self.ledger_url = urls
        self._workers: List[worker_lib.Worker] = []
        self.addCleanup(self._stop_workers)
        # Keep worker log lines out of the test output.
        quiet = contextlib.redirect_stdout(io.StringIO())
        quiet.__enter__()
        self.addCleanup(quiet.__exit__, None, None, None)

    def start_worker(self, name: str, faults: worker_lib.Faults) -> None:
        worker = worker_lib.Worker(name, self.coordinator_url,
                                   self.ledger_url, faults, token=TOKEN)
        thread = threading.Thread(target=worker.run, daemon=True)
        worker.thread = thread  # type: ignore[attr-defined]
        self._workers.append(worker)
        thread.start()

    def _stop_workers(self) -> None:
        for worker in self._workers:
            worker.stop.set()
        for worker in self._workers:
            worker.thread.join(timeout=10)  # type: ignore[attr-defined]

    def submit(self, workflow: Dict[str, Any]) -> None:
        status, _ = httpkit.call("POST", self.coordinator_url + "/workflows",
                                 workflow)
        self.assertEqual(status, 201)

    def wait_for(self, condition: Callable[[], bool],
                 timeout: float = 15.0) -> None:
        deadline = time.monotonic() + timeout
        while not condition():
            if time.monotonic() > deadline:
                self.fail(f"timed out; state: {self.store.snapshot()}")
            time.sleep(0.05)

    def events(self) -> Dict[str, int]:
        return self.store.snapshot()["event_totals"]

    def assert_audit_passes(self) -> None:
        results = audit.check(self.store.snapshot(), self.ledger.audit(),
                              self.store.export(), expected_workflows=1)
        self.assertEqual([r for r in results if not r.ok], [])


class RetryTest(unittest.TestCase):

    def test_repeated_server_error_is_returned_not_retried_forever(
            self) -> None:
        calls = []

        def always_500() -> Any:
            calls.append(1)
            return 500, {"error": "boom"}

        answer = worker_lib._retry(  # pylint: disable=protected-access
            always_500, time.monotonic() + 30, random.Random(1))
        self.assertEqual(answer[0], 500)
        self.assertEqual(len(calls), worker_lib.MAX_SERVER_ERRORS)

    def test_outage_is_retried_until_the_service_answers(self) -> None:
        answers = [httpkit.Unreachable("down")] * 3 + [(200, {"ok": 1})]

        def flaky() -> Any:
            answer = answers.pop(0)
            if isinstance(answer, Exception):
                raise answer
            return answer

        self.assertEqual(
            worker_lib._retry(  # pylint: disable=protected-access
                flaky, time.monotonic() + 30, random.Random(1)),
            (200, {"ok": 1}))


class HeartbeatTest(LiveSystemTestCase):

    def test_slow_step_keeps_its_lease_while_heartbeating(self) -> None:
        # The step takes twice the lease. Without heartbeats, the idle
        # second worker would take it over.
        self.submit(ONE_STEP)
        with mock.patch.object(worker_lib, "WORK_SECONDS", self.LEASE * 2):
            self.start_worker("slow", worker_lib.Faults())
            self.wait_for(lambda: self.events().get("leased", 0) >= 1)
            self.start_worker("thief", worker_lib.Faults())
            self.wait_for(
                lambda: self.store.counts()[store_lib.COMPLETED] == 1)
        self.assertEqual(self.events().get("lease_taken_over", 0), 0)
        step = self.store.snapshot()["workflows"][0]["steps"][0]
        self.assertEqual(step["attempts"], 1)
        self.assertEqual(step["fence"], 1)
        self.assert_audit_passes()


class ZombieTest(LiveSystemTestCase):

    def test_stalled_worker_is_fenced_off_and_drops_its_step(self) -> None:
        # "zombie" claims the step (token 1), then freezes for two leases
        # without heart-beating. "rescuer" takes over with token 2 and
        # finishes. When the zombie wakes and calls the ledger, the ledger
        # has seen token 2 for that key, so it answers STALE; the zombie
        # must then drop the step rather than report it.
        self.submit(ONE_STEP)
        self.start_worker("zombie", worker_lib.Faults(stall=1.0))
        self.wait_for(lambda: self.events().get("leased", 0) >= 1)
        time.sleep(self.LEASE * 1.3)  # Let the zombie's lease expire.
        self.start_worker("rescuer", worker_lib.Faults())
        self.wait_for(lambda: self.store.counts()[store_lib.COMPLETED] == 1)
        self.wait_for(lambda: self.ledger.audit()["attempts"]["stale"] >= 1)

        attempts = self.ledger.audit()["attempts"]
        self.assertEqual(attempts["applied"], 1)
        self.assertEqual(attempts["stale"], 1)
        self.assertEqual(self.events().get("lease_taken_over", 0), 1)
        # The zombie dropped the step instead of reporting it.
        time.sleep(0.3)
        self.assertEqual(self.events().get("stale_completion_rejected", 0), 0)
        step = self.store.snapshot()["workflows"][0]["steps"][0]
        self.assertEqual((step["fence"], step["status"]), (2, "DONE"))
        self.assert_audit_passes()


if __name__ == "__main__":
    unittest.main()
