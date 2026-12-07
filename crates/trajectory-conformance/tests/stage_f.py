"""Exercise incremental publication and read indexes through the normal CLI."""

import base64
import hashlib
import hmac
import json
from contextlib import ExitStack

from stage_b import isolated_stack
from stage_c import Trial, batch

START = "2026-11-20T12:00:00Z"
END = "2026-11-20T13:00:00Z"


def event(trace, run, name, kind, at, **fields):
    return dict(trace_id=trace, run_id=run, event_id=name, kind=kind, event_time=at, **fields)


def failed_page(trial, release):
    fast = trial.cli("failed", "--release", release, "--start", START, "--end", END)
    reference = trial.sql(
        f"""SELECT run_id,start_time FROM runs WHERE project_id='trajectory'
        AND status='error' AND start_time >= TIMESTAMP '{START}'
        AND start_time < TIMESTAMP '{END}'
        ORDER BY start_time DESC NULLS LAST,run_id,tenant_id,project_id,source_ns,trace_id LIMIT 20""",
        release,
    )
    assert fast == reference, (fast, reference)
    return [r["run_id"] for r in fast["rows"]]


def collect_nodes(trial, trace, page):
    release = page["release"]
    nodes = page["nodes"][:]
    while page.get("next_cursor"):
        page = trial.cli("trace", trace, "--page-size", "64", "--cursor", page["next_cursor"])
        assert page["release"] == release
        nodes.extend(page["nodes"])
    return nodes


def check_trace_index(trial, release):
    for table in ("runs", "trace_edges"):
        plan = trial.sql(
            f"EXPLAIN ANALYZE SELECT run_id FROM {table} WHERE trace_id='long/''trace'", release
        )["rows"]
        assert any("ScalarIndexQuery" in row["plan"] and "trace_id_btree" in row["plan"]
                   for row in plan), plan


def check():
    with isolated_stack("stage_f") as config, ExitStack() as stack:
        trial = Trial(*config)
        trial.start(stack, "ingest")
        trial.start(stack, "query")
        events = []
        for i in range(32):
            run = f"run-{i:02}"
            events.extend(
                [
                    event(run, run, "start", "run.started", START),
                    event(run, run, "end", "run.finished", END, status="error"),
                ]
            )
        trace = "long/'trace"
        root = "root-" + "ab9q" * 900  # An admitted key larger than a PostgreSQL B-tree tuple.
        events.append(event(trace, root, "root", "run.started", "2026-11-20T12:00:00.012340789Z"))
        for i in range(300):
            events.append(event(trace, root, f"e{i}", "tool.started", START, attempt_id=f"a{i:03}"))
        trial.accept(batch("first", 0, *events))
        tie = event("tie", "tie", "same", "run.finished", END, status="error")
        trial.accept(batch("higher-partition", 1, tie))
        trial.publish()
        check_trace_index(trial, "R1")
        assert trial.sql("SELECT DISTINCT tenant_id,project_id FROM runs", "R1")["rows"] == [
            {"tenant_id": "default", "project_id": "trajectory"}
        ]
        assert trial.admin("SELECT count(*) FROM release_index_page WHERE kind=0") == "0"
        assert trial.cli("run", "tie", "tie")["node"]["status"] == "error"
        assert failed_page(trial, "R1") == [f"run-{i:02}" for i in range(20)]
        first = trial.cli("trace", trace, "--release", "R1", "--page-size", "64")
        cursor = json.loads(base64.urlsafe_b64decode(first["next_cursor"].split(".")[0] + "==="))
        assert cursor["offset"] == 64 and cursor["after"]
        # Construct the older gateway's offset-only wire representation with this
        # isolated test catalog's signing key and check both continuations agree.
        cursor.pop("after")
        encoded = json.dumps(cursor, separators=(",", ":")).encode()
        secret = trial.admin("SELECT signing_key FROM release_head").encode()
        signature = hmac.new(secret, b"trace-v1\0" + encoded, hashlib.sha256).digest()
        legacy_token = ".".join(
            base64.urlsafe_b64encode(x).decode().rstrip("=") for x in (encoded, signature)
        )
        old_next = trial.cli("trace", trace, "--cursor", legacy_token, "--page-size", "2")
        new_next = trial.cli("trace", trace, "--cursor", first["next_cursor"], "--page-size", "2")
        assert old_next["release"] == new_next["release"] and old_next["nodes"] == new_next["nodes"]
        assert first["nodes"][0] == trial.cli("run", trace, root, "--release", "R1")["node"]
        assert trial.cli("run", trace, root, "--source", "otlp")["node"] is None
        # Suppress a corrected success, move a start out of the window and move
        # an attempt to another key. Previously issued cursors still see R1.
        corrections = [
            event("run-00", "run-00", "end", "run.finished", END, status="ok", revision=1),
            event("run-01", "run-01", "start", "run.started", END, revision=1),
            event(trace, root, "e0", "tool.started", START, attempt_id="replacement", revision=1),
        ]
        trial.accept(batch("correct", 1, *corrections))
        # Full replay encounters partition zero first when two payloads use the
        # same logical key and revision. Incremental replay must pick that winner.
        trial.accept(batch("lower-partition", 0, {**tie, "status": "ok"}))
        trial.publish()
        assert trial.cli("run", "tie", "tie")["node"]["status"] == "ok"
        assert trial.sql("SELECT partition FROM events WHERE trace_id='tie'")["rows"] == [
            {"partition": 0}
        ]
        assert failed_page(trial, "R2") == [f"run-{i:02}" for i in range(2, 22)]
        assert failed_page(trial, "R1")[0] == "run-00"
        assert trial.cli("run", "run-00", "run-00")["node"]["status"] == "ok"
        nodes = collect_nodes(trial, trace, first)
        assert [n["id"] for n in nodes] == [root, *(f"a{i:03}" for i in range(300))]
        current = trial.cli("trace", trace, "--page-size", "256")
        assert current["nodes"][1]["id"] == "a001"
        corrected_nodes = collect_nodes(trial, trace, current)
        # A losing fact still earns a raw receipt. All effective tables are reused.
        trial.accept(batch("stale", 1, events[1]))
        trial.publish()
        for name in ("events", "runs", "trace_edges", "tool_errors_per_5m"):
            assert (
                trial.admin(
                    f"SELECT count(DISTINCT tables->'{name}') FROM release WHERE id IN (2,3)"
                )
                == "1"
            ), name
        assert (
            trial.admin(
                "SELECT count(DISTINCT tables->'raw_receipts') FROM release WHERE id IN (2,3)"
            )
            == "2"
        )
        # Simulate a complete predecessor with no page directory. The next
        # writer process must resume from its cut and retain its table lineage.
        trial.admin("UPDATE release SET index_base=NULL WHERE id=3")
        scan = trial.cli("trace", trace, "--release", "R3", "--page-size", "64")
        assert collect_nodes(trial, trace, scan) == corrected_nodes
        old = trial.cli("trace", "run-00", "--release", "R3")
        assert trial.cli("run", "run-00", "run-00", "--release", "R3")["node"] == old["nodes"][0]
        trial.accept(batch("upgrade", 0, event("extra", "extra", "e", "run.started", START)))
        # Replaying the historical range would now fail the segment digest check.
        trial.admin("UPDATE segment SET digest='unreadable' WHERE object_key IN "
                    "(SELECT object_key FROM receipt_batch WHERE token='first')")
        trial.publish()
        assert trial.admin("SELECT index_base IS NULL FROM release WHERE id=4") == "t"
        assert trial.admin("SELECT count(*) FROM release_index_page WHERE release_id=4") == "0"
        assert trial.admin("SELECT count(DISTINCT tables->'raw_receipts'->>'uri') "
                           "FROM release WHERE id IN (3,4)") == "1"
        assert trial.sql("SELECT count(*) AS n FROM raw_receipts WHERE batch_token='upgrade'",
                         "R4")["rows"] == [{"n": 1}]
        assert trial.cli("trace", "run-00", "--release", "R4")["nodes"] == old["nodes"]
        upgraded = trial.cli("trace", trace, "--release", "R4", "--page-size", "64")
        assert collect_nodes(trial, trace, upgraded) == corrected_nodes
        assert failed_page(trial, "R4") == failed_page(trial, "R3")
        trial.accept(batch("pending", 1, event("pending", "pending", "e", "run.started", START)))
        assert trial.publish(compact=True) == "Published R5"
        assert trial.admin("SELECT count(DISTINCT input_cut) FROM release WHERE id IN (4,5)") == "1"
        # The raw receipts table has several small fragments. The rewrite must
        # create a new pinned version even with the old journal range unreadable.
        assert trial.admin("SELECT count(DISTINCT tables->'raw_receipts') "
                           "FROM release WHERE id IN (4,5)") == "2"
        assert collect_nodes(trial, trace, upgraded) == corrected_nodes
        check_trace_index(trial, "R5")
        assert collect_nodes(trial, trace, trial.cli("trace", trace, "--release", "R5")) == corrected_nodes
        assert trial.cli("run", "pending", "pending", "--release", "R5")["node"] is None
        assert trial.publish() == "Published R6"
        assert trial.cli("run", "pending", "pending", "--release", "R6")["node"]["id"] == "pending"
        print(
            "Stage F passed correction, ordered top-20, multi-page cursor, keyed run, delta reuse and legacy upgrade checks."
        )


if __name__ == "__main__":
    if not __debug__:
        raise SystemExit("Stage F requires Python assertions for conformance checks")
    check()
