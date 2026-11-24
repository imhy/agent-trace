import json
from http.server import BaseHTTPRequestHandler, HTTPServer
from pathlib import Path
import subprocess
import sys
import tempfile
from threading import Thread
import unittest

TOOLS = Path(__file__).resolve().parents[1] / "tools"
sys.path.insert(0, str(TOOLS))

from expected import expected
from generate import generate, PARCEL
from producer import replay


class FixtureTests(unittest.TestCase):
    def test_generator_is_byte_reproducible_across_processes(self):
        def output(seed):
            return subprocess.check_output([sys.executable, TOOLS / "generate.py", "--seed", str(seed)])

        sample = output(41)
        self.assertEqual(sample, output(41))
        self.assertNotEqual(sample, output(42))
        scenario = json.loads(sample)
        self.assertEqual({0, 1}, {b["partition"] for b in scenario["batches"].values()})
        self.assertEqual(9, len(expected(scenario)["R44"]["runs"]))

    def test_parcel_releases_match_the_worked_incident(self):
        # These values come directly from the timeline in framework Part II §4.
        scenario = json.loads(PARCEL.read_text())
        self.assertEqual(generate(42, 0), scenario)
        self.assertEqual(["B42", "B42"], scenario["releases"][0]["send"])
        self.assertIn("e19", [e["event_id"] for e in scenario["batches"]["B42"]["events"]])
        self.assertEqual("e17", scenario["batches"]["B43"]["events"][0]["event_id"])

        actual = expected(scenario)
        self.assertEqual({"R42", "R43"}, set(actual))
        clock = "2026-11-20T10:00:"
        first = {"attempt_id": "a1", "start": clock + "00.500Z", "status": "open"}
        second = {
            "attempt_id": "a2", "start": clock + "06.600Z", "end": clock + "07.400Z",
            "status": "ok", "retry_of": "a1",
        }
        for release, count in [("R42", 0), ("R43", 1)]:
            with self.subTest(release=release):
                root = {
                    "trace_id": "tr7", "run_id": "p7", "status": "ok", "failed_attempts": count,
                    "start": clock + "00.000Z", "end": clock + "08.000Z",
                }
                attempt = {**first, "status": "timeout", "end": clock + "06.500Z"} if count else first
                self.assertEqual(actual[release], {
                    "runs": [root],
                    "trace_trees": {"tr7": [{**root, "attempts": [attempt, second]}]},
                    "tool_errors_per_5m": {"2026-11-20T10:00:00Z": count},
                })

    def test_replayed_events_and_exact_five_minute_boundary(self):
        scenario = generate(42, 0)
        late = scenario["batches"]["B43"]["events"][0]
        late["event_time"] = "2026-11-20T10:05:00.000Z"
        scenario["batches"]["copy"] = {"partition": 0, "events": [late.copy()]}
        scenario["releases"][1]["send"].append("copy")
        self.assertEqual(expected(scenario)["R43"]["tool_errors_per_5m"], {
            "2026-11-20T10:00:00Z": 0, "2026-11-20T10:05:00Z": 1,
        })


class ProducerTests(unittest.TestCase):
    def test_ledger_preserves_lost_reply_retry_and_actual_receipts(self):
        sent = []

        class Handler(BaseHTTPRequestHandler):
            def do_POST(self):
                batch = json.loads(self.rfile.read(int(self.headers["Content-Length"])))
                sent.append(batch)
                if len(sent) == 1:
                    return  # Drop the connection before sending a reply.
                if any(prior["batch_token"] == batch["batch_token"] and prior != batch
                       for prior in sent[:-1]):
                    self.send_response(409)
                    self.end_headers()
                    self.wfile.write(b'{"error":"token conflict"}')
                    return
                self.send_response(200)
                self.end_headers()
                result = {"incarnation": "test", "partition": batch["partition"],
                          "batch_seq": 42 if batch["batch_token"] == "B42" else 43, "ordinal": 0}
                self.wfile.write(json.dumps(result).encode())

            def log_message(self, *args):
                pass

        with HTTPServer(("127.0.0.1", 0), Handler) as server, tempfile.TemporaryDirectory() as folder:
            thread = Thread(target=server.serve_forever)
            thread.start()
            try:
                endpoint = f"http://127.0.0.1:{server.server_port}/batches"
                ledger = Path(folder) / "producer.jsonl"
                scenario = generate(42, 0)
                self.assertEqual(1, replay(scenario, endpoint, ledger))
                scenario["batches"]["B43"]["events"][0]["status"] = "error"
                self.assertEqual(1, replay(scenario, endpoint, ledger))
                entries = [json.loads(line) for line in ledger.read_text().splitlines()]
            finally:
                server.shutdown()
                thread.join()

        self.assertEqual([e["batch"] for e in entries if e["kind"] == "send"], sent)
        self.assertEqual(sent[0], sent[1])
        self.assertEqual([e["kind"] for e in entries[:6]],
                         ["send", "unknown_outcome", "send", "receipt", "send", "receipt"])
        self.assertNotEqual(entries[0]["producer_run"], entries[6]["producer_run"])
        self.assertEqual(len(entries), 12)
        for request, response in zip(entries[::2], entries[1::2]):
            self.assertEqual(request["attempt"], response["attempt"])
            self.assertEqual(request["producer_run"], response["producer_run"])
        self.assertEqual(entries[3]["receipt"], {
            "incarnation": "test", "partition": 0, "batch_seq": 42, "ordinal": 0,
        })
        self.assertEqual(entries[7]["receipt"], entries[9]["receipt"])
        self.assertEqual(entries[11]["kind"], "http_error")
        self.assertEqual(entries[11]["http_status"], 409)
        self.assertEqual(json.loads(entries[11]["response"]), {"error": "token conflict"})
