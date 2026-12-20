"""Tiny JSON-over-HTTP helpers shared by every PHOENIX service.

Standard library only. The server side wraps `ThreadingHTTPServer` with a
route table, a request size limit and strict JSON parsing, so bad input gets
a clear 4xx answer instead of a stack trace. The client side turns every
network problem into one exception type, so callers have a single thing to
retry on.

Internal routes (the ones workers use) can require a shared per-run token in
the X-Phoenix-Token header. The supervisor makes a fresh random token for
each run and hands it to its children only, so another program on the same
machine cannot claim steps, forge completions or write to the ledger.
"""

import hmac
import http.client
import http.server
import json
import socket
import socketserver
import sys
import urllib.error
import urllib.request
from typing import Any, Callable, Dict, FrozenSet, List, Optional, Tuple

# Requests bigger than this are refused with 413. Workflow inputs are small;
# anything larger is a mistake or an attack.
MAX_BODY_BYTES = 64 * 1024

TOKEN_HEADER = "X-Phoenix-Token"
# The process environment variable the supervisor uses to pass the token.
TOKEN_ENV = "PHOENIX_TOKEN"
# Slow or stuck clients are dropped after this long, so they cannot hold
# server threads forever.
SOCKET_TIMEOUT_SECONDS = 10

# A handler gets the parsed JSON body (None for GET) and returns
# (status, json_body).
Handler = Callable[[Any], Tuple[int, Any]]

# Every PHOENIX call goes to 127.0.0.1. Ignore HTTP_PROXY and the OS proxy
# settings, which on a corporate laptop would send local calls to a proxy.
_OPENER = urllib.request.build_opener(urllib.request.ProxyHandler({}))


class HttpError(Exception):
    """Raised by a handler to send an error response."""

    def __init__(self, status: int, message: str) -> None:
        super().__init__(message)
        self.status = status
        self.message = message


class Unreachable(Exception):
    """The other service could not be reached, or did not answer in time."""


class JsonServer(http.server.ThreadingHTTPServer):
    """A threaded HTTP server that routes requests to JSON handlers.

    Attributes:
        routes: Maps (method, path) to a handler.
        static: Maps a GET path to (content_type, bytes) served as-is.
        token: If set, paths in `protected` need this token in the
            X-Phoenix-Token header.
        protected: Paths that require the token.
    """

    daemon_threads = True

    def __init__(self, port: int, routes: Dict[Tuple[str, str], Handler],
                 static: Optional[Dict[str, Tuple[str, bytes]]] = None,
                 host: str = "127.0.0.1", token: Optional[str] = None,
                 protected: FrozenSet[str] = frozenset()) -> None:
        self.routes = routes
        self.static = static or {}
        self.token = token
        self.protected = protected
        super().__init__((host, port), _RequestHandler)

    def server_bind(self) -> None:
        """Binds without the reverse-DNS lookup HTTPServer normally does.

        HTTPServer.server_bind calls socket.getfqdn(), which can hang for
        many seconds on macOS. We only serve 127.0.0.1, so skip it.
        """
        socketserver.TCPServer.server_bind(self)
        host, port = self.server_address[:2]
        self.server_name = host
        self.server_port = port


    def handle_error(self, request: Any, client_address: Any) -> None:
        """Reports a failed connection in one line, not a stack trace.

        A client that hangs up mid-request (common when chaos kills a
        worker) is normal, so it is not reported at all.
        """
        err = sys.exc_info()[1]
        if isinstance(err, (ConnectionError, TimeoutError)):
            return
        sys.stderr.write(f"connection from {client_address[0]} failed: "
                         f"{err!r}\n")


class _RequestHandler(http.server.BaseHTTPRequestHandler):
    """Parses the request, calls the route, writes JSON back."""

    server: JsonServer
    protocol_version = "HTTP/1.1"
    # socketserver applies this to the connection; http.server then drops a
    # request that stalls (e.g. a body shorter than its Content-Length).
    timeout = SOCKET_TIMEOUT_SECONDS

    def do_GET(self) -> None:  # http.server API, pylint: disable=invalid-name
        """Serves a static page or a GET route."""
        path = self.path.split("?", 1)[0]
        if path in self.server.static:
            content_type, body = self.server.static[path]
            self._send(200, body, content_type)
            return
        self._dispatch("GET", path, None)

    def do_POST(self) -> None:  # http.server API, pylint: disable=invalid-name
        """Reads a JSON body and runs the POST route."""
        path = self.path.split("?", 1)[0]
        try:
            body = self._read_json_body()
        except HttpError as err:
            self._send_json(err.status, {"error": err.message})
            return
        self._dispatch("POST", path, body)

    def _read_json_body(self) -> Any:
        if self.headers.get("Transfer-Encoding"):
            # We cannot skip a chunked body safely, so drop the connection
            # rather than read its leftovers as the next request.
            self.close_connection = True
            raise HttpError(411, "chunked bodies are not supported; send "
                            "Content-Length")
        length_header = self.headers.get("Content-Length")
        if length_header is None:
            raise HttpError(411, "Content-Length header is required")
        length_header = length_header.strip()
        # int() would also accept "1_0" or "+5"; only plain digits are valid.
        # Also caps the digits, since int() refuses over 4300 of them.
        if (not length_header.isascii() or not length_header.isdigit()
                or len(length_header) > 12):
            self.close_connection = True
            raise HttpError(400, "Content-Length must be a whole number")
        length = int(length_header)
        if length > MAX_BODY_BYTES:
            # Close the connection rather than read a huge body we refuse.
            self.close_connection = True
            raise HttpError(
                413, f"body is {length} bytes, limit is {MAX_BODY_BYTES}")
        raw = self.rfile.read(length)
        if not raw:
            return {}
        try:
            return parse_json(raw.decode("utf-8"))
        except (UnicodeDecodeError, ValueError) as err:
            raise HttpError(400, f"body is not valid JSON: {err}") from err

    def _authorised(self, path: str) -> bool:
        if self.server.token is None or path not in self.server.protected:
            return True
        given = self.headers.get(TOKEN_HEADER, "")
        return hmac.compare_digest(given.encode("utf-8", "replace"),
                                   self.server.token.encode())

    def _dispatch(self, method: str, path: str, body: Any) -> None:
        handler = self.server.routes.get((method, path))
        if handler is None:
            known_paths = {p for (_m, p) in self.server.routes}
            status = 405 if path in known_paths else 404
            self._send_json(status, {"error": f"no route {method} {path}"})
            return
        if not self._authorised(path):
            self._send_json(401, {"error": f"{path} is internal; it needs "
                                  f"this run's {TOKEN_HEADER}"})
            return
        try:
            status, payload = handler(body)
        except HttpError as err:
            status, payload = err.status, {"error": err.message}
        except UnicodeEncodeError:
            # E.g. a lone surrogate (\ud800) that SQLite cannot store.
            status, payload = 400, {"error": "text contains characters "
                                    "that are not valid Unicode"}
        except OverflowError:
            status, payload = 400, {"error": "a number is out of range"}
        except Exception as err:  # pylint: disable=broad-except
            # Last line of defence: report, don't crash the server thread.
            sys.stderr.write(f"internal error on {method} {path}: {err!r}\n")
            status, payload = 500, {"error": "internal error"}
        self._send_json(status, payload)

    def _send_json(self, status: int, payload: Any) -> None:
        body = b"" if payload is None else json.dumps(payload).encode()
        self._send(status, body, "application/json")

    def _send(self, status: int, body: bytes, content_type: str) -> None:
        try:
            self.send_response(status)
            self.send_header("Content-Type", content_type)
            self.send_header("Content-Length", str(len(body)))
            self.send_header("Cache-Control", "no-store")
            self.end_headers()
            self.wfile.write(body)
        except ConnectionError:
            # The client went away (broken pipe, reset, or on Windows
            # aborted); nothing useful to do.
            pass

    # pylint: disable-next=redefined-builtin
    def log_message(self, format: str, *args: Any) -> None:
        """Silences the default one-line-per-request access log."""


def _reject_constant(name: str) -> Any:
    raise ValueError(f"{name} is not allowed in JSON")


def parse_json(text: str) -> Any:
    """Parses JSON strictly: no NaN or Infinity, and no crash on deep nesting.

    Raises:
        ValueError: For any invalid input, including nesting so deep that
            Python's parser runs out of stack (RecursionError on 3.10-3.13).
    """
    try:
        return json.loads(text, parse_constant=_reject_constant)
    except RecursionError as err:
        raise ValueError("JSON is nested too deeply") from err


def call(method: str, url: str, body: Any = None,
         timeout: float = 5.0,
         token: Optional[str] = None) -> Tuple[int, Any]:
    """Sends one JSON request.

    Args:
        method: "GET" or "POST".
        url: Full URL.
        body: JSON-serialisable body for POST.
        timeout: Seconds to wait for connect plus reply.
        token: Sent as the X-Phoenix-Token header, for internal routes.

    Returns:
        (status, parsed JSON body or None). 4xx and 5xx are returned, not
        raised, because callers often treat them as normal answers.

    Raises:
        Unreachable: If the service is down, refused the connection, timed
            out, or sent something that is not JSON.
    """
    data = None if body is None else json.dumps(body).encode()
    request = urllib.request.Request(url, data=data, method=method)
    if data is not None:
        request.add_header("Content-Type", "application/json")
    if token is not None:
        request.add_header(TOKEN_HEADER, token)
    try:
        with _OPENER.open(request, timeout=timeout) as response:
            return response.status, _parse(response.read())
    except urllib.error.HTTPError as err:
        with err:  # Closes the response, which holds the socket.
            return err.code, _parse(err.read())
    except (urllib.error.URLError, http.client.HTTPException,
            ConnectionError, socket.timeout, TimeoutError,
            ValueError) as err:
        # HTTPException covers a reply cut short by a killed service.
        raise Unreachable(f"{method} {url}: {err}") from err


def _parse(raw: bytes) -> Any:
    if not raw:
        return None
    try:
        return json.loads(raw.decode("utf-8"))
    except (UnicodeDecodeError, json.JSONDecodeError) as err:
        raise Unreachable(f"reply is not JSON: {err}") from err


def free_ports(count: int) -> List[int]:
    """Asks the OS for `count` different free TCP ports on localhost.

    All sockets stay open until every port is chosen, so the ports are
    distinct. Another program could still take one before we bind it;
    that small window is acceptable for a local demo.
    """
    sockets = []
    try:
        for _ in range(count):
            sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
            sockets.append(sock)
            sock.bind(("127.0.0.1", 0))
        return [sock.getsockname()[1] for sock in sockets]
    finally:
        for sock in sockets:
            sock.close()
