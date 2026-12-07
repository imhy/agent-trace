"""Count actual S3 response payload bytes for one isolated query process."""

import contextlib
import http.client
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import threading
import time
from urllib.parse import urlsplit


@contextlib.contextmanager
def query_meter(endpoint, *, count_path=None, observe_request=None):
    upstream = urlsplit(endpoint)
    condition = threading.Condition()
    counts = {"bytes": 0, "gets": 0, "heads": 0, "errors": 0}
    active = 0

    class Handler(BaseHTTPRequestHandler):
        protocol_version = "HTTP/1.1"
        disable_nagle_algorithm = True

        def forward(self):
            nonlocal active
            measured = count_path is None or count_path(urlsplit(self.path).path)
            with condition:
                active += 1
            connect = http.client.HTTPSConnection if upstream.scheme == "https" else http.client.HTTPConnection
            conn = connect(upstream.hostname, upstream.port, timeout=120)
            try:
                if measured and observe_request is not None:
                    with condition:
                        observe_request(time.time_ns(), self.command, self.path)
                # Retain the Host used by the client's AWS signature.
                conn.request(self.command, self.path, headers=dict(self.headers))
                response = conn.getresponse()
                self.send_response_only(response.status)
                for name, value in response.getheaders():
                    if name.lower() not in ("connection", "transfer-encoding"):
                        self.send_header(name, value)
                if response.getheader("Content-Length") is None:
                    self.send_header("Connection", "close")
                    self.close_connection = True
                self.end_headers()
                with condition:
                    counts["heads" if self.command == "HEAD" else "gets"] += int(measured)
                    counts["errors"] += int(measured and response.status >= 500)
                while data := response.read(64 * 1024):
                    with condition:
                        counts["bytes"] += len(data) if measured else 0
                    self.wfile.write(data)
            finally:
                conn.close()
                with condition:
                    active -= 1
                    condition.notify_all()

        do_HEAD = do_GET = forward

        def log_message(self, *args):
            pass

    def snapshot():
        with condition:
            if not condition.wait_for(lambda: active == 0, timeout=120):
                raise TimeoutError("query object reads did not finish")
            return counts.copy()

    with ThreadingHTTPServer(("127.0.0.1", 0), Handler) as server:
        thread = threading.Thread(target=server.serve_forever, daemon=True)
        thread.start()
        try:
            yield "http://127.0.0.1:" + str(server.server_port), snapshot
        finally:
            server.shutdown()
            thread.join()
