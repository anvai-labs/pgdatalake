"""Loopback catalog and object store for conditional range and revocation checks."""
import hashlib
import re
from contextlib import contextmanager
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from threading import Thread
import time


@contextmanager
def revocable_origins(objects, *, traffic=None, preconditions=None, interrupt=None, probes=None, delay=None,
                      hold_range=None):
    """Fake catalog + object store whose paths can be dynamically denied (403)
    to exercise #100 per-handle authorization under parallel fan-out.  `delay`
    is an optional callable giving, per request path, seconds to wait before
    answering (a slow catalog). A true hold_range(path, start, stop) result
    closes a deliberately abandoned GET without sending its response."""
    calls = []
    denied = set()

    class Origin(BaseHTTPRequestHandler):
        def respond(self):
            calls.append((self.command, self.path))
            if self.command in {"POST", "PUT", "DELETE"}:
                self.send_error(405)
                return
            if self.path in denied or any(self.path.endswith(s) for s in denied):
                self.send_error(403)
                return
            if self.path not in objects:
                self.send_error(404)
                return
            if delay is not None:
                time.sleep(delay(self.path) or 0)
            data = objects[self.path]
            if data is None:  # Inject a malformed-request response for one object.
                self.send_error(400)
                return
            size = len(data)
            byte_range = self.headers.get("Range")
            tag = ('"' + hashlib.md5(data, usedforsecurity=False).hexdigest() + '"'
                   if traffic is not None else '"fixture"')
            if self.headers.get("If-Match", tag) != tag:
                if preconditions is not None:
                    preconditions.append((self.path, byte_range))
                self.send_error(412)
                return
            if (probes is not None and self.command == "GET" and byte_range == "bytes=0-0"
                    and self.headers.get("If-Match") == tag):
                probes.append(self.path)
            start, end = 0, size
            if byte_range:
                match = re.fullmatch(r"bytes=(\d+)-(\d*)", byte_range)
                if not match or int(match[1]) >= size:
                    self.send_error(416)
                    return
                start = int(match[1])
                end = min(int(match[2]) + 1, size) if match[2] else size
            if hold_range is not None and self.command == "GET" and hold_range(self.path, start, end):
                self.close_connection = True
                return
            if byte_range:
                self.send_response(206)
                self.send_header("Content-Range", f"bytes {start}-{end - 1}/{size}")
                data = data[start:end]
            else:
                self.send_response(200)
            # Announce the full range and close after a partial body. A
            # subsequent SDK request would receive an ordinary exact tail.
            declared = len(data)
            if interrupt is not None and self.command == "GET" and byte_range:
                cut = interrupt.pop((self.path, byte_range), None)
                if cut is not None:
                    data = data[:cut]
                    self.close_connection = True
            if traffic is not None:
                traffic.append((self.path, bool(byte_range), len(data)))
            self.send_header("ETag", tag)
            self.send_header("Last-Modified", "Wed, 01 Jan 2025 00:00:00 GMT")
            self.send_header("Content-Length", str(declared))
            self.end_headers()
            if self.command == "GET":
                self.wfile.write(data)

        do_GET = do_HEAD = do_POST = do_PUT = do_DELETE = respond

        def log_message(self, *_args):
            pass

    with ThreadingHTTPServer(("127.0.0.1", 0), Origin) as server:
        worker = Thread(target=server.serve_forever)
        worker.start()
        try:
            yield f"http://127.0.0.1:{server.server_port}", calls, denied
        finally:
            server.shutdown()
            worker.join()
