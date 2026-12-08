"""Compare public list and witness operators on pinned, independently inventoried time strata."""
import json
import subprocess
from collections import defaultdict
from datetime import datetime, timedelta, timezone
from unittest.mock import patch
from urllib.parse import unquote, urlsplit

from scoped_stack import batch, event, scoped_stack
from stage_b import BIN, sql_admin
from stage_e_meter import query_meter


def seed(s, count, width, stride):
    assert count % width == 0 and width % stride == 0
    expected = {}
    timestamps = []
    base = datetime(2026, 1, 1, tzinfo=timezone.utc)
    for start in range(0, count, width):
        stratum = start // width
        timestamp = base + timedelta(minutes=stratum)
        timestamps.append(timestamp)
        events = []
        for i in range(start, start + width):
            run, trace = f"r{i:07}", f"trace-{stratum:04}"
            status = "error" if i % stride == 0 else "ok"
            events.extend([
                event(run, trace=trace, time=timestamp.isoformat()),
                event(run, "run.finished", trace=trace, status=status,
                      time=(timestamp + timedelta(seconds=1)).isoformat()),
            ])
            expected[run] = (stratum, trace, status)
        s.send(0, batch(f"stratum-{stratum}", events))
        s.project()
    db = s.env[0]["DATABASE_URL"]
    release, pin = json.loads(sql_admin(db,
        "SELECT json_build_array(id,tables->'runs') FROM release ORDER BY id DESC LIMIT 1"))
    assert release == len(timestamps)
    probe = BIN / "examples/row_mapping_trial"
    snapshot, = json.loads(subprocess.check_output([probe, "--inventory"], input=json.dumps([pin]),
                                                   env=s.env[0], text=True))
    assert snapshot["pin"] == pin
    fragments = defaultdict(set)
    seen = set()
    for row in snapshot["rows"]:
        run = row["run_id"]
        stratum = expected[run][0]
        assert run not in seen and datetime.fromisoformat(row["start_time"]) == timestamps[stratum]
        seen.add(run)
        fragments[row["_rowaddr"] >> 32].add(stratum)
    assert seen == expected.keys()
    files = {}
    for fragment in snapshot["fragments"]:
        if strata := fragments.pop(fragment["id"], None):
            for path in fragment["files"]:
                assert path not in files
                files[path] = {"fragment": fragment["id"], "strata": sorted(strata)}
    assert not fragments and files
    return expected, release, {
        "version": pin["version"], "rows_per_stratum": width, "data_files": files,
        "start_times_utc": [t.isoformat() for t in timestamps],
    }


def cold_reads(s, request, oracle, inventory):
    files = inventory["data_files"]
    observed = []
    def observe(_when, method, target):
        path = unquote(urlsplit(target).path)
        if method == "GET" and "/runs.lance/data/" in path:
            observed.append(path.split("/runs.lance/data/")[-1])

    env = s.env[0]
    with query_meter(env.get("AWS_ENDPOINT_URL", "http://127.0.0.1:9000"), observe_request=observe) as (proxy, counter), patch.dict(
            env, AWS_ENDPOINT_URL=proxy, TRAJECTORY_MEASURE_RUN_SCAN="1"):
        s.restart_query()
        before = counter()
        observed.clear()
        answer = request()
        oracle(answer)
        after = counter()
        wire = {k: after[k] - before[k] for k in before}
        assert wire["gets"] and wire["bytes"] and not wire["errors"], wire
        assert observed and set(observed) <= files.keys(), (observed, files)
        records = [json.loads(line.removeprefix("run_scan_metrics ")) for line in
                   (s.path / "trajectory-query").read_text().splitlines() if line.startswith("run_scan_metrics ")]
        record, = records
    nodes = record["scan_nodes"]
    counts = [n["counters"]["rows_scanned"] for n in nodes if "rows_scanned" in n["counters"]]
    assert counts, record
    opened = {stratum for name in observed for stratum in files[name]["strata"]}
    all_strata = set(range(len(inventory["start_times_utc"])))
    return {
        "object_store": wire, "run_file_gets": len(observed), "opened_run_files": sorted(set(observed)),
        "opened_strata": sorted(opened), "pruned_strata": sorted(all_strata - opened),
        "scan_nodes": nodes, "rows_scanned_by_plan": sum(counts), "plan": record["plan"],
    }


def paired(p, measure):
    variants = []
    inventories = {}
    width, stride = p["operator_stratum_rows"], p["operator_match_stride"]
    for n in p["history_sizes"]:
        with scoped_stack() as s:
            expected, release, inventory = seed(s, n, width, stride)
            inventories[str(n)] = inventory
            matches = {run: (st, trace) for run, (st, trace, status) in expected.items() if status == "error"}
            assert len(matches) * stride == n
            page = sorted(matches, key=lambda run: (-matches[run][0], run))[:8]
            expected_witnesses = {("native", trace, run) for run, (_, trace) in matches.items()}
            cuts = {s.scopes[0]: release}

            def list_oracle(answer):
                ids = [row["run_id"] for row in answer["rows"]]
                assert answer["cuts"] == cuts and ids == page
                assert all(row["status"] == "error" and row["trace_id"] == matches[row["run_id"]][1]
                           for row in answer["rows"])
                return ids

            def witness_oracle(answer):
                assert answer["release"] == release
                keys = []
                for entity in answer["entities"]:
                    key = tuple(entity["id"])
                    witness = dict(zip(("source_ns", "trace_id", "run_id"), key, strict=True))
                    assert entity["witnesses"] == [witness] * 65, key
                    keys.append(key)
                assert len(keys) == len(expected_witnesses) and set(keys) == expected_witnesses
                return sorted(keys)

            for physical in [False, True]:
                requests = [
                    ("topk", "list", {"cuts": cuts, "size": 8, "filter": {"status": "error"}}, list_oracle),
                    ("scoped_exists", "witness", {
                        "scope": s.scopes[0], "release": release, "entity": "run",
                        "clauses": [{"scope": "self", "predicates": [{"field": "status", "eq": "error"}]}] * 65,
                    }, witness_oracle),
                ]
                for query, operation, body, oracle in requests:
                    def request():
                        return s.api(operation, {**body, "physical": physical})
                    row = measure(s, request, oracle, p["cases"], "physical" if physical else "reference")
                    row.update(rows=n, release=release, query=query, qualifying_rows=len(matches),
                               selectivity=len(matches) / n)
                    if operation == "witness":
                        answer = request()
                        row.update(scanned_rows=answer["scanned_rows"], input_bytes=answer["input_bytes"])
                    row.update(cold_reads(s, request, oracle, inventory))
                    variants.append(row)
    return {
        "variants": variants, "inventories": inventories,
        "strata_boundary": "A cold GET of any runs data file opens every time stratum with a live row in that file. "
                           "All data, metadata and index requests are charged to object_store.",
        "rows_boundary": "Sum of rows_scanned counters in the executed DataFusion plan. "
                         "Object I/O also covers any bounds probe issued during planning.",
    }
