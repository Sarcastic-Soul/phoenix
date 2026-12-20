"""Tiny JSON-over-HTTP helpers shared by every PHOENIX service.

Standard library only. The server side wraps `ThreadingHTTPServer` with a
route table, a request size limit and strict JSON parsing, so bad input gets
a clear 4xx answer instead of a stack trace. The client side turns every
network problem into one exception type, so callers have a single thing to
retry on.
"""

import http.server
import json
import socket
import socketserver
import sys
import urllib.error
import urllib.request
from typing import Any, Callable, Dict, Optional, Tuple

# Requests bigger than this are refused with 413. Workflow inputs are small;
# anything larger is a mistake or an attack.
MAX_BODY_BYTES = 64 * 1024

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
    """

    daemon_threads = True

    def __init__(self, port: int, routes: Dict[Tuple[str, str], Handler],
                 static: Optional[Dict[str, Tuple[str, bytes]]] = None,
                 host: str = "127.0.0.1") -> None:
        self.routes = routes
        self.static = static or {}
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


class _RequestHandler(http.server.BaseHTTPRequestHandler):
    """Parses the request, calls the route, writes JSON back."""

    server: JsonServer
    protocol_version = "HTTP/1.1"

    def do_GET(self) -> None:  # http.server API, pylint: disable=invalid-name
        path = self.path.split("?", 1)[0]
        if path in self.server.static:
            content_type, body = self.server.static[path]
            self._send(200, body, content_type)
            return
        self._dispatch("GET", path, None)

    def do_POST(self) -> None:  # http.server API, pylint: disable=invalid-name
        path = self.path.split("?", 1)[0]
        try:
            body = self._read_json_body()
        except HttpError as err:
            self._send_json(err.status, {"error": err.message})
            return
        self._dispatch("POST", path, body)

    def _read_json_body(self) -> Any:
        length_header = self.headers.get("Content-Length")
        if length_header is None:
            raise HttpError(411, "Content-Length header is required")
        try:
            length = int(length_header)
        except ValueError as err:
            raise HttpError(400, "Content-Length is not a number") from err
        if length < 0:
            raise HttpError(400, "Content-Length is negative")
        if length > MAX_BODY_BYTES:
            # Close the connection rather than read a huge body we refuse.
            self.close_connection = True
            raise HttpError(
                413, f"body is {length} bytes, limit is {MAX_BODY_BYTES}")
        raw = self.rfile.read(length)
        if not raw:
            return {}
        try:
            return json.loads(raw.decode("utf-8"))
        except (UnicodeDecodeError, json.JSONDecodeError) as err:
            raise HttpError(400, f"body is not valid JSON: {err}") from err

    def _dispatch(self, method: str, path: str, body: Any) -> None:
        handler = self.server.routes.get((method, path))
        if handler is None:
            known_paths = {p for (_m, p) in self.server.routes}
            status = 405 if path in known_paths else 404
            self._send_json(status, {"error": f"no route {method} {path}"})
            return
        try:
            status, payload = handler(body)
        except HttpError as err:
            status, payload = err.status, {"error": err.message}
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
        except (BrokenPipeError, ConnectionResetError):
            pass  # The client went away; nothing useful to do.

    def log_message(self, format: str, *args: Any) -> None:  # pylint: disable=redefined-builtin
        """Silences the default one-line-per-request access log."""


def call(method: str, url: str, body: Any = None,
         timeout: float = 5.0) -> Tuple[int, Any]:
    """Sends one JSON request.

    Args:
        method: "GET" or "POST".
        url: Full URL.
        body: JSON-serialisable body for POST.
        timeout: Seconds to wait for connect plus reply.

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
    try:
        with _OPENER.open(request, timeout=timeout) as response:
            return response.status, _parse(response.read())
    except urllib.error.HTTPError as err:
        return err.code, _parse(err.read())
    except (urllib.error.URLError, ConnectionError, socket.timeout,
            TimeoutError, ValueError) as err:
        raise Unreachable(f"{method} {url}: {err}") from err


def _parse(raw: bytes) -> Any:
    if not raw:
        return None
    try:
        return json.loads(raw.decode("utf-8"))
    except (UnicodeDecodeError, json.JSONDecodeError) as err:
        raise Unreachable(f"reply is not JSON: {err}") from err


def free_port() -> int:
    """Asks the OS for a free TCP port on localhost.

    There is a small window where another program could take the port
    before we bind it. That is acceptable for a local demo.
    """
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as sock:
        sock.bind(("127.0.0.1", 0))
        return sock.getsockname()[1]
