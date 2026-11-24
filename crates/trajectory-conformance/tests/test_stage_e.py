"""The Stage E metrics use exclusive release cuts and actual object response bodies."""

from http.client import HTTPConnection
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from tempfile import TemporaryDirectory
from threading import Thread
import unittest
from unittest.mock import patch
from urllib.parse import urlsplit

from stage_e_meter import query_meter
from stage_e_report import distribution, publication_metrics


class StageEMetrics(unittest.TestCase):
    def test_visibility_follows_exclusive_partition_cuts(self):
        # R2 only covers new input on partition zero. R3 predates its client's observed ACK.
        releases = "1|2|1|1000000000\n2|3|1|7000000000\n3|3|2|8000000000"
        acks = {"a": {"ack_ns": 1000000000, "receipt": {"partition": 0, "batch_seq": 2}},
                "b": {"ack_ns": 8000000001, "receipt": {"partition": 1, "batch_seq": 1}}}
        load = {"start_ns": 1000000000, "end_ns": 8000000000, "seconds": 7, "database_commits": 21}
        with TemporaryDirectory() as temp, patch("stage_e_report.sql_admin", side_effect=[releases, "2"]):
            metrics, final, visible = publication_metrics("db", load, acks, Path(temp))
        self.assertEqual((3, {"a": 2, "b": 3}), (final, visible))
        self.assertEqual(metrics["ack_to_sealed_ms"], distribution([0, 6000]))
        self.assertEqual(metrics["releases_during_load"], 2)
        self.assertEqual(metrics["batches_visible_within_5s"], 1)

    def test_meter_counts_returned_bytes_and_excludes_head(self):
        class Origin(BaseHTTPRequestHandler):
            def do_HEAD(self):
                self.send_response(200)
                self.send_header("Content-Length", "1000")
                self.end_headers()

            def do_GET(self):
                if self.headers.get("Range") != "bytes=20-22":
                    self.send_error(400)
                    return
                self.send_response(206)
                self.send_header("Content-Length", "3")
                self.end_headers()
                self.wfile.write(b"abc")

            def log_message(self, *args):
                pass

        with ThreadingHTTPServer(("127.0.0.1", 0), Origin) as upstream:
            thread = Thread(target=upstream.serve_forever)
            thread.start()
            try:
                with query_meter(f"http://127.0.0.1:{upstream.server_port}") as (url, counts):
                    conn = HTTPConnection(urlsplit(url).netloc, timeout=5)
                    try:
                        conn.request("HEAD", "/object")
                        self.assertEqual(conn.getresponse().read(), b"")
                        conn.request("GET", "/object", headers={"Range": "bytes=20-22"})
                        self.assertEqual(conn.getresponse().read(), b"abc")
                        self.assertEqual(counts(), {"gets": 1, "heads": 1, "bytes": 3, "errors": 0})
                    finally:
                        conn.close()
            finally:
                upstream.shutdown()
                thread.join()
