"""Tests for the HTTP layer: bad input gets a clear 4xx, never a crash.

A real coordinator and ledger run in this process on free ports, so these
tests are fast and need no subprocesses.
"""

import json
import os
import socket
import urllib.error
import urllib.request
import tempfile
import threading
import unittest
from typing import Any, Tuple
from unittest import mock

from phoenix import coordinator as coordinator_lib
from phoenix import httpkit
from phoenix import ledger as ledger_lib
from phoenix import ledger_server
from phoenix import store as store_lib

TOKEN = "test-token"
GOOD = {"id": "tx-1", "steps": ["debit", "credit"],
        "input": {"from": "acct-01", "to": "acct-02", "amount": 5}}


def _start(server: httpkit.JsonServer) -> str:
    threading.Thread(target=server.serve_forever, kwargs={
        "poll_interval": 0.05}, daemon=True).start()
    return f"http://127.0.0.1:{server.server_address[1]}"


def _post_raw(url: str, body: bytes) -> Tuple[int, Any]:
    """POSTs raw bytes with the test token (for bodies json.dumps refuses)."""
    request = urllib.request.Request(url, data=body, method="POST")
    request.add_header("Content-Type", "application/json")
    request.add_header(httpkit.TOKEN_HEADER, TOKEN)
    try:
        with urllib.request.urlopen(request, timeout=5) as reply:
            return reply.status, json.loads(reply.read())
    except urllib.error.HTTPError as err:
        with err:
            return err.code, json.loads(err.read())


def _raw(url: str, request: bytes) -> bytes:
    """Sends raw bytes and returns the raw reply (for malformed requests)."""
    host, port = url.rsplit(":", 1)
    with socket.create_connection(("127.0.0.1", int(port)), timeout=5) as s:
        s.sendall(request)
        return s.recv(65536)


class ServersTestCase(unittest.TestCase):
    """A coordinator and a ledger, both requiring TOKEN on internal routes."""

    def setUp(self) -> None:
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)  # Runs last: after the DBs close.
        self.store = store_lib.Store(os.path.join(tmp.name, "c.db"))
        self.addCleanup(self.store.close)
        self.ledger = ledger_lib.Ledger(os.path.join(tmp.name, "l.db"))
        self.addCleanup(self.ledger.close)
        coordinator = coordinator_lib.Coordinator(self.store)
        servers = [
            httpkit.JsonServer(0, coordinator.routes(), token=TOKEN,
                               protected=coordinator_lib.WORKER_ROUTES),
            httpkit.JsonServer(0, ledger_server.routes(self.ledger),
                               token=TOKEN,
                               protected=ledger_server.WORKER_ROUTES),
        ]
        for server in servers:
            self.addCleanup(server.server_close)
            self.addCleanup(server.shutdown)
        self.coordinator_url, self.ledger_url = map(_start, servers)

    def post(self, path: str, body: Any, token: str = TOKEN,
             base: str = "") -> Tuple[int, Any]:
        return httpkit.call("POST", (base or self.coordinator_url) + path,
                            body, token=token)


class TokenTest(ServersTestCase):

    def test_internal_routes_refuse_calls_without_the_token(self) -> None:
        self.post("/workflows", GOOD)
        for path in sorted(coordinator_lib.WORKER_ROUTES):
            with self.subTest(path):
                status, _ = self.post(path, {"worker": "evil"}, token=None)
                self.assertEqual(status, 401)
        status, _ = self.post("/claim", {"worker": "evil"}, token="wrong")
        self.assertEqual(status, 401)
        op = {"type": "debit", "account": "acct-01", "amount": 5}
        status, _ = self.post("/apply", {"key": "k/0", "fence": 9,
                                         "op": op}, token=None,
                              base=self.ledger_url)
        self.assertEqual(status, 401)
        self.assertEqual(self.ledger.audit()["total_balance"], 10_000)

    def test_public_routes_need_no_token(self) -> None:
        status, _ = self.post("/workflows", GOOD, token=None)
        self.assertEqual(status, 201)
        status, _ = httpkit.call("GET", self.coordinator_url + "/state")
        self.assertEqual(status, 200)

    def test_token_holder_can_claim(self) -> None:
        self.post("/workflows", GOOD)
        status, body = self.post("/claim", {"worker": "w1"})
        self.assertEqual(status, 200)
        self.assertEqual(body["task"]["fence"], 1)


class BadInputTest(ServersTestCase):

    def test_bad_bodies_get_400_and_the_server_keeps_working(self) -> None:
        cases = {
            "fence zero": ("/complete", {"workflow_id": "tx-1", "idx": 0,
                                         "fence": 0, "result": None}),
            "huge int": ("/heartbeat", {"workflow_id": "tx-1", "idx": 0,
                                        "fence": 2**70}),
            "negative idx": ("/heartbeat", {"workflow_id": "tx-1",
                                            "idx": -1, "fence": 1}),
            "list as id": ("/heartbeat", {"workflow_id": ["x"], "idx": 0,
                                          "fence": 1}),
            "error not text": ("/fail", {"workflow_id": "tx-1", "idx": 0,
                                         "fence": 1, "error": {"a": 1}}),
            "huge amount": ("/workflows", {**GOOD, "input": {
                **GOOD["input"], "amount": 10**30}}),
            "lone surrogate id": ("/workflows", {**GOOD, "id": "\ud800"}),
            "account as dict": ("/workflows", {**GOOD, "input": {
                **GOOD["input"], "from": {"a": 1}}}),
            "unbalanced": ("/workflows", {**GOOD, "steps": ["debit"]}),
            "not an object": ("/workflows", [1, 2, 3]),
        }
        for name, (path, body) in cases.items():
            with self.subTest(name):
                status, reply = self.post(path, body)
                self.assertEqual(status, 400, reply)
                self.assertIn("error", reply)
        status, _ = self.post("/workflows", GOOD)
        self.assertEqual(status, 201)

    def test_true_is_not_a_fencing_token(self) -> None:
        # JSON true would compare equal to token 1 if it slipped through.
        self.post("/workflows", GOOD)
        _, claimed = self.post("/claim", {"worker": "w1"})
        self.assertEqual(claimed["task"]["fence"], 1)
        for path, extra in (("/heartbeat", {}), ("/complete", {"result": 1}),
                            ("/fail", {"error": "x"})):
            with self.subTest(path):
                status, _ = self.post(path, {"workflow_id": "tx-1", "idx": 0,
                                             "fence": True, **extra})
                self.assertEqual(status, 400)
        self.assertEqual(self.store.snapshot()["event_totals"].get(
            "step_done", 0), 0)

    def test_nan_in_a_worker_report_is_refused(self) -> None:
        self.post("/workflows", GOOD)
        self.post("/claim", {"worker": "w1"})
        raw = b'{"workflow_id": "tx-1", "idx": 0, "fence": 1, "result": NaN}'
        status, _ = _post_raw(self.coordinator_url + "/complete", raw)
        self.assertEqual(status, 400)
        op = (b'{"key": "k/0", "fence": 1, "op": {"type": "credit", '
              b'"account": "acct-01", "amount": NaN}}')
        status, _ = _post_raw(self.ledger_url + "/apply", op)
        self.assertEqual(status, 400)

    def test_ledger_refuses_keys_with_control_characters(self) -> None:
        op = {"type": "credit", "account": "acct-01", "amount": 5}
        status, _ = self.post("/apply", {"key": "a\n", "fence": 1, "op": op},
                              base=self.ledger_url)
        self.assertEqual(status, 400)

    def test_forged_completion_with_token_zero_is_refused(self) -> None:
        # Token 0 never belongs to a lease, so it is refused outright.
        self.post("/workflows", GOOD)
        status, _ = self.post("/complete", {"workflow_id": "tx-1", "idx": 0,
                                            "fence": 0, "result": 1})
        self.assertEqual(status, 400)
        self.assertEqual(self.store.counts()[store_lib.RUNNING], 1)

    def test_ledger_status_route_checks_its_input(self) -> None:
        good = {"workflow_id": "wf", "idx": 0, "step": "debit", "fence": 1}
        bad = [{**good, "workflow_id": ""}, {**good, "idx": -1},
               {**good, "idx": True}, {**good, "fence": 0},
               {**good, "step": "a\n"}, [good]]
        for body in bad:
            with self.subTest(body=body):
                status, _ = self.post("/status", body,
                                      base=self.ledger_url)
                self.assertEqual(status, 400)
        status, reply = self.post("/status", good, base=self.ledger_url)
        self.assertEqual((status, reply["outcome"]), (200, "applied"))

    def test_ledger_status_route_needs_the_token(self) -> None:
        body = {"workflow_id": "wf", "idx": 0, "step": "debit", "fence": 1}
        status, _ = self.post("/status", body, base=self.ledger_url,
                              token=None)
        self.assertEqual(status, 401)

    def test_ledger_refuses_out_of_range_fences(self) -> None:
        op = {"type": "credit", "account": "acct-01", "amount": 5}
        for fence in (0, -1, 2**63, True):
            with self.subTest(fence=fence):
                status, _ = self.post("/apply", {"key": "k/0", "fence": fence,
                                                 "op": op},
                                      base=self.ledger_url)
                self.assertEqual(status, 400)

    def test_nan_and_invalid_json_are_400(self) -> None:
        for raw in (b'{"amount": NaN}', b"{not json", b"\xff\xfe"):
            with self.subTest(raw=raw):
                reply = _raw(self.coordinator_url,
                             b"POST /workflows HTTP/1.1\r\nHost: x\r\n"
                             b"Content-Length: " + str(len(raw)).encode()
                             + b"\r\n\r\n" + raw)
                self.assertTrue(reply.startswith(b"HTTP/1.1 400"), reply)

    def test_framing_errors_get_clear_codes(self) -> None:
        cases = {
            "no length": (b"POST /workflows HTTP/1.1\r\nHost: x\r\n\r\n",
                          b"411"),
            "chunked with a length too": (
                b"POST /workflows HTTP/1.1\r\nHost: x\r\n"
                b"Content-Length: 2\r\nTransfer-Encoding: chunked\r\n\r\n"
                b"2\r\n{}\r\n0\r\n\r\n", b"411"),
            "unicode digit length": (
                "POST /workflows HTTP/1.1\r\nHost: x\r\n"
                "Content-Length: \u00b2\r\n\r\n".encode("utf-8"), b"400"),
            "chunked": (b"POST /workflows HTTP/1.1\r\nHost: x\r\n"
                        b"Transfer-Encoding: chunked\r\n\r\n2\r\n{}\r\n0"
                        b"\r\n\r\n", b"411"),
            "odd length": (b"POST /workflows HTTP/1.1\r\nHost: x\r\n"
                           b"Content-Length: 1_0\r\n\r\n", b"400"),
            "endless length": (b"POST /workflows HTTP/1.1\r\nHost: x\r\n"
                               b"Content-Length: " + b"9" * 5000 +
                               b"\r\n\r\n", b"400"),
            "too big": (b"POST /workflows HTTP/1.1\r\nHost: x\r\n"
                        b"Content-Length: 99999999\r\n\r\n", b"413"),
            "unknown path": (b"GET /nope HTTP/1.1\r\nHost: x\r\n\r\n",
                             b"404"),
            "wrong method": (b"GET /workflows HTTP/1.1\r\nHost: x\r\n\r\n",
                             b"405"),
        }
        for name, (request, code) in cases.items():
            with self.subTest(name):
                reply = _raw(self.coordinator_url, request)
                self.assertTrue(reply.startswith(b"HTTP/1.1 " + code), reply)

    def test_deep_nesting_never_escapes_as_recursion_error(self) -> None:
        # Python 3.10-3.13 parse JSON recursively and raise RecursionError
        # on deep nesting; newer versions may parse it. Either way the
        # caller must only ever see a result or a ValueError (a 400).
        deep = "[" * 200_000 + "]" * 200_000
        try:
            self.assertIsInstance(httpkit.parse_json(deep), list)
        except ValueError:
            pass


class LeaseSettingTest(unittest.TestCase):

    def test_bad_lease_settings_fall_back_to_the_default(self) -> None:
        default = coordinator_lib.LEASE_SECONDS
        cases = {"nan": default, "inf": default, "0": default,
                 "1e9": default, "abc": default, "": default, "1.5": 1.5}
        for text, expected in cases.items():
            with self.subTest(text=text):
                with mock.patch.dict(os.environ,
                                     {coordinator_lib.LEASE_ENV: text}):
                    self.assertEqual(coordinator_lib.lease_from_env(),
                                     expected)


if __name__ == "__main__":
    unittest.main()
