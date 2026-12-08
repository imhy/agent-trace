"""Exercise incremental publication and read indexes through the normal CLI."""

import argparse
import base64
import hashlib
import hmac
import json
from contextlib import ExitStack
from pathlib import Path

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
        assert trial.admin("SELECT count(*) FROM release_index_page") == "0"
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


def check_row_remap(stack):
    import subprocess
    from stage_b import BIN, sql_admin

    scope = stack.scopes[0]
    pins = [json.loads(sql_admin(stack.env[0]["DATABASE_URL"],
            f"SELECT tables->'runs' FROM release WHERE id={cut}")) for cut in (1, 2, 3)]
    probe = BIN / "examples/row_mapping_trial"
    snapshots = json.loads(subprocess.check_output([probe], input=json.dumps(pins),
                           env=stack.env[0], text=True))
    addresses, points = [], []
    for release, (pin, snapshot) in enumerate(zip(pins, snapshots, strict=True), 1):
        assert snapshot["pin"] == pin
        rows = {row["trace_id"]: row for row in snapshot["rows"]}
        assert len(snapshot["rows"]) == 2 and set(rows) == {"a","b"}
        for trace, row in rows.items():
            expected = "ok" if trace == "a" and release >= 2 else "error"
            req = dict(scope=scope, source_ns="native", trace_id=trace, run_id="tie", release=release)
            answer = stack.api("get-run",req)
            node = answer["run"]
            assert (answer["release"],node["scope"],node["source_ns"],node["trace_id"],node["run_id"],node["status"]) == (
                release,scope,"native",trace,"tie",expected)
            assert row["status"] == expected and node["revision"] == row["revision"]
            assert "_rowaddr" not in node and "_rowid" not in node
            points.append(dict(release=release,trace=trace,run="tie",expected=expected,actual=node["status"],revision=node["revision"]))
        addresses.append({trace: row["_rowaddr"] for trace,row in rows.items()})
    assert any(f["deletion_file"] for f in snapshots[1]["fragments"]), snapshots[1]
    assert addresses[0]["a"] != addresses[1]["a"] and addresses[0]["b"] == addresses[1]["b"]
    assert addresses[1]["b"] != addresses[2]["b"], addresses
    with probe.open("rb") as handle:
        digest = hashlib.file_digest(handle, "sha256").hexdigest()
    return dict(index="I19", points=points, snapshots=snapshots, addresses=addresses, probe_sha256=digest)


def rank_twenty(verify_row_remap=False):
    import subprocess
    from scoped_stack import TOKEN, batch as scoped_batch, event as run_event, rejects, scoped_stack
    from stage_b import BIN

    with scoped_stack() as s:
        scope = s.scopes[0]
        ids = [f"r{i:02d}" for i in range(1, 20)]
        population = [(run, run, f"2026-01-01T12:{60-i:02d}:00Z") for i, run in enumerate(ids, 1)]
        population.extend([("tie", "b", "2026-01-01T01:00:00Z"), ("tie", "a", "2026-01-01T01:00:00Z"),
                           ("hidden", "denied", "2026-01-01T23:00:00Z")])
        events = []
        for run, trace, time in population:
            events.extend([run_event(run, trace=trace, time=time),
                           run_event(run, "run.finished", trace=trace, time=time, status="error")])
        events.append(run_event("no-start", "run.finished", trace="missing", status="error"))
        s.send(0, scoped_batch("rank-boundary", events))
        s.project()
        window = {"start":"2026-01-01T00:00:00Z","end":"2026-01-02T00:00:00Z"}
        query = {"cuts":{scope:1}, "size":20, "filter":{"status":"error", **window}}
        def identity(rows):
            return [(row["trace_id"], row["run_id"]) for row in rows]
        expected = [(r, r) for r in ids]
        first = s.api("list", query)
        assert identity(first["rows"]) == [*expected, ("a", "tie")]
        assert s.api("list", {**query, "physical":False})["rows"] == first["rows"]
        planned = s.api("list", {**query, "physical":True})
        assert planned["rows"] == first["rows"] and "status_order_key_btree" in planned["physical_plan"]
        for bounds, winners in [
            ({}, [*expected, ("a", "tie"), ("b", "tie"), ("missing", "no-start")]),
            ({"end": "2026-01-01T01:00:00Z"}, []),
            ({"start": "2026-01-01T12:58:00Z"}, expected[:2]),
        ]:
            selection = {**query, "size": 32, "filter": {"status": "error", **bounds}}
            for physical in (False, True):
                assert identity(s.api("list", {**selection, "physical": physical})["rows"]) == winners
        reference = s.sql("""AT RELEASE 'R1' SELECT trace_id,run_id FROM runs
            WHERE status='error' AND run_id <> 'hidden'
            AND start_time >= TIMESTAMP '2026-01-01' AND start_time < TIMESTAMP '2026-01-02'
            ORDER BY start_time DESC NULLS LAST,run_id,tenant_id,project_id,source_ns,trace_id LIMIT 20""")
        assert identity(reference) == identity(first["rows"])
        timed = s.api("status", {"scope":scope, "release":1, **window})
        assert [row["run_id"] for row in timed["rows"]] == [*ids, "tie"]
        reader = dict(s.env[0], TRAJECTORY_API_TOKEN=TOKEN)
        args = [BIN/"trajectory", "failed", "--release", "R1", "--start", window["start"], "--end", window["end"]]
        assert json.loads(subprocess.check_output(args, env=reader))["rows"] == timed["rows"]
        assert identity(json.loads(subprocess.check_output([*args, "--identities"], env=reader))["rows"]) == identity(first["rows"])
        # The same restricted reader has no arbitrary SQL or full-trace grant.
        for command in (["sql","SELECT * FROM runs"], ["trace","denied"]):
            denied = subprocess.run([BIN/"trajectory", *command], env=reader, capture_output=True)
            assert denied.returncode != 0 and b"requires" in denied.stderr, denied
        corrections = [run_event("tie", "run.finished", trace="a",
                       time="2026-01-01T01:00:00Z", status="ok", revision=1)]
        # Replace enough physical rows in the first fragment to make a Lance
        # deletion rewrite eligible. These changes preserve their Q03 order.
        corrections.extend(run_event(run, "run.finished", trace=trace, time=time, status="error",
                                     user_id="updated-owner", revision=1) for run, trace, time in population[:8])
        s.send(0, scoped_batch("correct-tie", corrections))
        s.project()
        s.project(compact=True)
        for release in (2, 3):
            fresh = s.api("list", {**query, "cuts":{scope:release}})
            assert identity(fresh["rows"]) == [*expected, ("b", "tie")] and fresh["next_cursor"] is None
        last = s.api("list", {"cursor":first["next_cursor"]})
        assert last["cuts"] == {scope:1} and identity(last["rows"]) == [("b", "tie")] and last["next_cursor"] is None
        assert len(s.api("status", {"scope":scope, **window, "cursor":timed["next_cursor"]})["rows"]) == 1
        rejects(s.api, "list", {"cursor":first["next_cursor"], "filter":{"status":"ok"}})
        remap = check_row_remap(s) if verify_row_remap else None
        s.grants[scope]["hidden_runs"].append("tie")
        s.write_policy()
        rejects(s.api, "list", {"cursor":first["next_cursor"]})
        assert [row["run_id"] for row in json.loads(subprocess.check_output(args, env=reader))["rows"]] == ids
        # The newest fragment alone has enough eligible errors for a bound.
        # Its first 24 rows by time are hidden and earlier fragments still win ties.
        added = [(f"x{i:02}", f"x{i:02}", f"2026-01-01T12:{31+i:02}:00Z") for i in range(24)]
        hidden = [("hidden", f"masked-{i:02}", "2026-01-01T23:59:00Z") for i in range(24)]
        rows = []
        for run, trace, at in added + hidden:
            rows.extend([run_event(run, trace=trace, time=at),
                         run_event(run, "run.finished", trace=trace, time=at, status="error")])
        s.send(0, scoped_batch("fragment-bound", rows))
        assert s.project().strip() == "Published R4"
        # Stable sort on time after the complete ID tie-break.
        ledger = sorted(population[:19] + added, key=lambda r: (r[0], r[1]))
        ledger.sort(key=lambda r: r[2], reverse=True)
        wanted = [(trace, run) for run, trace, _ in ledger]
        for physical in (False, True):
            bounded = s.api("list", {**query, "cuts": {scope: 4}, "physical": physical})
            assert identity(bounded["rows"]) == wanted[:20]
            continued = s.api("list", {"cursor": bounded["next_cursor"], "size": 20, "physical": physical})
            assert identity(continued["rows"]) == wanted[20:40]
            bottom = s.api("list", {"cursor": continued["next_cursor"], "size": 20, "physical": physical})
            assert identity(bottom["rows"]) == wanted[40:] and bottom["next_cursor"] is None
        new_args = [("R4" if arg == "R1" else arg) for arg in args]
        assert identity(json.loads(subprocess.check_output([*new_args, "--identities"], env=reader))["rows"]) == wanted[:20]
        return {"family": "Q03", "fixture": "stage_f.py:rank_twenty", "caller": "fixture-reader",
                "scope": scope, "first_request": query, "window": window, "first_release": 1,
                "expected_page_one": [*expected, ("a", "tie")], "actual_page_one": identity(first["rows"]),
                "sql_page_one": identity(reference), "expected_continuation": [("b", "tie")],
                "actual_continuation": identity(last["rows"]), "continuation_cuts": last["cuts"],
                "fresh_compacted_page": identity(fresh["rows"]), "revoked_cursor": "denied",
                "fragment_bound_expected": wanted[:20], "fragment_bound_actual": identity(bounded["rows"]),
                **({"row_remap":remap} if remap else {})}


if __name__ == "__main__":
    if not __debug__:
        raise SystemExit("Stage F requires Python assertions for conformance checks")
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--query-report", type=Path)
    parser.add_argument("--verify-row-remap", action="store_true")
    args = parser.parse_args()
    check()
    from query_run_orders import smoke as run_orders
    evidence = rank_twenty(args.verify_row_remap)
    evidence["run_orders"] = run_orders()
    if args.query_report:
        args.query_report.write_text(json.dumps(evidence, indent=2) + "\n")
    print("Q03 passed the rank-20 collision across correction, compaction and revocation.")
