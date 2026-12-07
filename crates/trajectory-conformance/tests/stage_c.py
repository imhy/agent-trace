"""Exercise segment-journal identity, recovery and window updates through the public services."""

import argparse
from concurrent.futures import ThreadPoolExecutor
from contextlib import ExitStack
from datetime import datetime, timezone
import hashlib
import json
import subprocess
from threading import Event
import time
from urllib.request import Request
from uuid import uuid4

from stage_b import BIN, SUITE, isolated_stack, ready, service, sql_admin
from expected import expected
from producer import record, submit


PARCEL = json.loads((SUITE / "fixtures/parcel.json").read_text())["batches"]


class Trial:
    def __init__(self, env, directory, schema, url):
        self.env, self.directory, self.schema, self.url = env, directory, schema, url
        self.ledger = directory / "producer.jsonl"

    def start(self, stack, name, checkpoint=None):
        env = dict(self.env)
        if checkpoint:
            env.update(TRAJECTORY_TEST_PAUSE_AT=checkpoint,
                       TRAJECTORY_TEST_READY_FILE=str(self.directory / "checkpoint"))
        args = ["--once"] if name == "writer" else []
        proc = stack.enter_context(service("trajectory-" + name, env, self.directory, *args))
        if name != "writer":
            ready(proc, env["TRAJECTORY_INGEST_ADDR" if name == "ingest" else "TRAJECTORY_FLIGHT_ADDR"])
        return proc

    def send(self, batch):
        attempt = uuid4().hex
        with self.ledger.open("a") as ledger:
            record(ledger, kind="send", attempt=attempt, batch=batch)
            request = Request(self.env["TRAJECTORY_INGEST_URL"] + "/v1/batches",
                              data=json.dumps(batch).encode(),
                              headers={"Authorization": "Bearer " + self.env["TRAJECTORY_API_TOKEN"],
                                       "Content-Type": "application/json"})
            outcome = submit(request)
            record(ledger, attempt=attempt, **outcome)
        return outcome

    def accept(self, batch):
        result = self.send(batch)
        assert result["kind"] == "receipt", result
        return result["receipt"]

    def publish(self, *, compact=False):
        return subprocess.check_output([BIN / "trajectory-writer", "--compact" if compact else "--once"],
                                       env=self.env, text=True, timeout=60).strip()

    def cli(self, *args):
        return json.loads(subprocess.check_output([BIN / "trajectory", *args],
                                                  env=self.env, text=True, timeout=60))

    def sql(self, statement, release=None):
        prefix = f"AT RELEASE '{release}' " if release else ""
        return self.cli("sql", prefix + statement)

    def admin(self, statement):
        return sql_admin(self.url, f"SET search_path TO {self.schema}; " + statement)


def batch(token, partition, *events):
    return {"batch_token": token, "partition": partition, "events": list(events)}


def identity():
    with isolated_stack("stage_c") as config, ExitStack() as stack:
        trial = Trial(*config)
        trial.start(stack, "ingest")
        trial.start(stack, "query")
        first = {"batch_token": "B42", **PARCEL["B42"]}
        with ThreadPoolExecutor(max_workers=4) as pool:
            receipts = list(pool.map(trial.accept, [first] * 4))
        assert all(receipt == receipts[0] for receipt in receipts)
        conflict = trial.send({**first, "partition": 1})
        assert (conflict["kind"], conflict["http_status"]) == ("http_error", 409)
        assert trial.publish() == "Published R1"
        late = PARCEL["B43"]["events"][0]
        trial.accept(batch("B43", 1, late))
        assert trial.publish() == "Published R2"
        for release, failed, revision in [("R1", 0, 1), ("R2", 1, 2)]:
            row = trial.sql("SELECT revision, failed_attempts FROM runs", release)["rows"]
            assert row == [{"revision": revision, "failed_attempts": failed}], row
        trial.accept(batch("duplicate", 0, late))
        assert trial.publish() == "Published R3"
        assert trial.sql("SELECT revision FROM runs")["rows"] == [{"revision": 2}]
        other = {**late, "event_id": "e17-copy"}
        other_trace = {**late, "trace_id": "other"}
        trial.accept(batch("distinct", 0, other, other_trace))
        assert trial.publish() == "Published R4"
        facts = trial.sql("SELECT trace_id, event_id FROM events WHERE event_id LIKE 'e17%' "
                          "ORDER BY trace_id, event_id")["rows"]
        assert [(r["trace_id"], r["event_id"]) for r in facts] == [
            ("other", "e17"), ("tr7", "e17"), ("tr7", "e17-copy")]
        assert trial.sql("SELECT COUNT(*) AS n FROM raw_receipts")["rows"] == [{"n": 9}]
        print("E2/E5 passed concurrent retries, token conflicts, scoped event identity and run revisions.", flush=True)


def window_corrections():
    late = PARCEL["B43"]["events"][0]
    # The first correction lands exactly on a boundary after UTC conversion.
    moved = {**late, "revision": 1, "event_time": "2026-11-20T11:05:00+01:00"}
    batches = {
        **PARCEL,
        "unrelated": {"partition": 0, "events": [{**late, "event_id": "other",
                      "attempt_id": "a3", "event_time": "2026-11-20T10:20:01Z"}]},
        "moved": {"partition": 1, "events": [moved]},
        "stale": {"partition": 0, "events": [late]},
        "corrected": {"partition": 1, "events": [{**late, "revision": 2, "status": "ok"}]},
    }
    releases = [{"id": f"R{i}", "send": tokens} for i, tokens in enumerate([
        ["B42", "unrelated"], ["B43"], ["moved"], ["stale"], ["corrected"]], start=1)]
    answers = expected({"batches": batches, "releases": releases})
    with isolated_stack("stage_c") as config, ExitStack() as stack:
        trial = Trial(*config)
        trial.start(stack, "ingest")
        trial.start(stack, "query")
        for release in releases:
            for token in release["send"]:
                trial.accept({"batch_token": token, **batches[token]})
            assert trial.publish() == "Published " + release["id"]
        for release, answer in answers.items():
            rows = trial.sql("SELECT * FROM tool_errors_per_5m", release)["rows"]
            counts = {datetime.fromisoformat(r["window_start"]).astimezone(timezone.utc): r["error_count"]
                      for r in rows}
            assert all(r["project_id"] == "trajectory" for r in rows)
            assert len(rows) == len(counts)
            assert counts == {datetime.fromisoformat(k): v for k, v in answer["tool_errors_per_5m"].items()}
        unchanged = trial.admin("SELECT COUNT(DISTINCT tables->'tool_errors_per_5m') FROM release WHERE id IN (3,4)")
        assert unchanged == "1", "stale revision rewrote the aggregate"
    print("E6 passed late arrivals, UTC boundaries, moved corrections, empty windows and stale revisions.", flush=True)


POINTS = ("after-object-write", "after-catalog-commit", "after-staging", "after-publish")
PARCEL_ANSWERS = expected({"batches": PARCEL, "releases": [
    {"id": "R1", "send": ["B42"]}, {"id": "R2", "send": ["B43"]}]})


def observed_snapshot(trial, pin=None):
    # One statement binds every relation to the same manifest, even during publication.
    observed = trial.sql("""
        WITH nodes AS (
          SELECT source_ns, trace_id, run_id, run_id AS id, 'run' AS kind, parent_run_id AS parent_id,
                 CAST(NULL AS VARCHAR) AS retry_of, status, start_time, end_time, failed_attempts, revision
          FROM runs WHERE trace_id='tr7'
          UNION ALL
          SELECT source_ns, trace_id, run_id, from_id, 'attempt', to_id, retry_of, status, start_time, end_time, NULL, NULL
          FROM trace_edges WHERE kind='attempt_of' AND trace_id='tr7')
        SELECT nodes.*, (SELECT COUNT(*) FROM raw_receipts) AS receipts,
               (SELECT COUNT(*) FROM events) AS facts, (SELECT COUNT(*) FROM trace_edges) AS edges,
               (SELECT COUNT(*) FROM tool_errors_per_5m) AS windows, w.*
        FROM nodes CROSS JOIN tool_errors_per_5m w ORDER BY kind DESC, id""", pin)
    release = observed["release"]
    if pin:
        assert release == pin, (release, pin)
    reference = PARCEL_ANSWERS[release]["trace_trees"]["tr7"][0]
    expected_count = len(PARCEL["B42"]["events"]) + int(release == "R2")
    trace = trial.cli("trace", "tr7", "--release", release)
    assert trace["release"] == release and not trace.get("next_cursor")
    keys = ("source_ns", "trace_id", "run_id", "id", "kind", "parent_id", "retry_of", "status",
            "start_time", "end_time", "failed_attempts", "revision")
    assert len(observed["rows"]) == len(trace["nodes"]) == 1 + len(reference["attempts"])
    for row, node, wanted in zip(observed["rows"], trace["nodes"], [reference, *reference["attempts"]]):
        assert (row["receipts"], row["facts"], row["edges"]) == (expected_count, expected_count, 3), row
        assert all(row.get(k) == node.get(k) for k in keys), (row, node)
        assert node.get("revision") == (int(release[1:]) if "run_id" in wanted else None)
        assert node["id"] == wanted.get("attempt_id", wanted.get("run_id"))
        assert node["status"] == wanted["status"] and node.get("failed_attempts") == wanted.get("failed_attempts")
        assert node.get("parent_id") == (reference["run_id"] if "attempt_id" in wanted else None)
        assert node.get("retry_of") == wanted.get("retry_of")
        for field in ("start", "end"):
            actual = node.get(field + "_time")
            assert (datetime.fromisoformat(actual) if actual else None) == (
                datetime.fromisoformat(wanted[field]) if field in wanted else None)
    windows = PARCEL_ANSWERS[release]["tool_errors_per_5m"]
    start, count = next(iter(windows.items()))
    for row in observed["rows"]:
        assert row["windows"] == 1 and row["project_id"] == "trajectory"
        assert datetime.fromisoformat(row["window_start"]) == datetime.fromisoformat(start)
        assert row["error_count"] == count
    return release


def monitor(trial, stop, started):
    while not stop.is_set():
        observed_snapshot(trial)
        started.set()


def ledger_match(trial):
    sends, acknowledged = {}, {}
    for entry in map(json.loads, trial.ledger.read_text().splitlines()):
        if entry["kind"] == "send":
            sends[entry["attempt"]] = entry["batch"]
        elif entry["kind"] == "receipt":
            receipt = entry["receipt"]
            body = sends[entry["attempt"]]
            digest = hashlib.sha256(json.dumps(body).encode()).hexdigest()
            assert receipt["event_count"] == len(body["events"])
            for i, event in enumerate(body["events"]):
                key = (receipt["incarnation"], receipt["partition"], receipt["batch_seq"], receipt["ordinal"] + i)
                value = (body["batch_token"], event["trace_id"], event["event_id"], "segments/" + digest)
                assert acknowledged.setdefault(key, value) == value
    rows = trial.sql("SELECT * FROM raw_receipts", "R2")["rows"]
    assert len(rows) == len(acknowledged) == 6
    for row in rows:
        key = tuple(row[k] for k in ("incarnation", "partition", "batch_seq", "ordinal"))
        assert acknowledged.pop(key) == tuple(row[k] for k in ("batch_token", "trace_id", "event_id", "evidence_ref"))
    assert not acknowledged


def wait_checkpoint(trial, process, point):
    marker = trial.directory / "checkpoint"
    deadline = time.monotonic() + 45
    while time.monotonic() < deadline:
        assert process.poll() is None, (point, process.returncode)
        if marker.exists() and marker.read_text() == point:
            return
        time.sleep(0.02)
    raise AssertionError(f"Timed out at {point}. Build binaries with the crash-tests feature.")


def crash(point):
    with isolated_stack("stage_c") as config, ExitStack() as stack, ThreadPoolExecutor(2) as pool:
        trial = Trial(*config)
        ingest = trial.start(stack, "ingest")
        trial.start(stack, "query")
        trial.accept({"batch_token": "B42", **PARCEL["B42"]})
        assert trial.publish() == "Published R1"
        # Give every crash trial a fresh immutable object.
        late = {"batch_token": "B43-" + uuid4().hex, **PARCEL["B43"]}
        ingest_crash = point in POINTS[:2]
        if ingest_crash:
            ingest.terminate()
            ingest.wait(timeout=10)
            victim = trial.start(stack, "ingest", point)
        else:
            trial.accept(late)
        started, stop = Event(), Event()
        reader = pool.submit(monitor, trial, stop, started)
        try:
            while not started.wait(0.1):
                if reader.done():
                    reader.result()
            if ingest_crash:
                pending = pool.submit(trial.send, late)
            else:
                victim = trial.start(stack, "writer", point)
            wait_checkpoint(trial, victim, point)
            visible = "R2" if point == "after-publish" else "R1"
            assert observed_snapshot(trial) == visible
            registration = trial.admin("SELECT row_to_json(r) FROM receipt_batch r WHERE partition=1")
            assert bool(registration) == (point != "after-object-write"), (point, registration)
            if not ingest_crash:
                intent = json.loads(trial.admin("SELECT row_to_json(w) FROM work_intent w WHERE predecessor=1"))
                assert intent["state"] == ("published" if point == "after-publish" else "staging")
            victim.kill()
            assert victim.wait(timeout=10) == -9
            if ingest_crash:
                assert pending.result(timeout=10)["kind"] == "unknown_outcome"
                trial.start(stack, "ingest")
                accepted = trial.accept(late)
                if registration:
                    stored = json.loads(registration)
                    assert all(stored[k] == accepted[k] for k in ("partition", "batch_seq", "incarnation", "event_count"))
            published = trial.publish()
            assert published == ("" if point == "after-publish" else "Published R2"), published
            assert observed_snapshot(trial) == "R2"
        finally:
            stop.set()
            reader.result(timeout=60)
        if not ingest_crash:
            state = trial.admin(f"SELECT state FROM work_intent WHERE id='{intent['id']}'")
            assert state == ("published" if point == "after-publish" else "superseded")
        assert trial.admin("SELECT count(*) FROM work_intent WHERE state='staging'") == "0"
        assert trial.admin("SELECT count(*) FROM release") == "2"
        observed_snapshot(trial, "R1")
        ledger_match(trial)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--point", choices=POINTS, help="run one crash boundary (default: all four)")
    parser.add_argument("--repetitions", type=int, default=20)
    args = parser.parse_args()
    if args.repetitions < 1:
        parser.error("--repetitions must be positive")
    identity()
    window_corrections()
    for point in ([args.point] if args.point else POINTS):
        for repetition in range(1, args.repetitions + 1):
            try:
                crash(point)
            except Exception as error:
                error.add_note(f"{point}, repetition {repetition} of {args.repetitions}")
                raise
        print(f"{point}: {args.repetitions} kills passed ledger, whole-release and SQL/GetTrace checks.", flush=True)
