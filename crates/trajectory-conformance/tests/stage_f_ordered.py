"""Measure the first failed-run page on two pinned cuts with identical authorized winners."""

import argparse
from datetime import datetime, timedelta, timezone
import hashlib
import json
from pathlib import Path
import random
import re
from subprocess import check_output

from scoped_stack import OPERATOR, TOKEN, batch, event, scoped_stack
from stage_b import BIN
from stage_e import write_json
from stage_e_meter import query_meter
from stage_e_report import distribution

# Fix the workload and read budget before scoring. The trace-page E14 gate is separate.
PROFILE = {
    "seed": 42, "cold_warm_pairs": 20, "history_multiple": 10,
    "cold_primary_p95_byte_ratio_max": 2,
    "cells": {"primary": [2100, 21], "zero": [1000, 0], "sparse": [1000, 1],
              "dense": [1000, 100]},
    "cache": "restart gateway per cold request; immediate repeat for warm; shared object store",
    "latency": "connected Flight client, first query RPC through final batch; direct endpoint",
    "io": "separate paired pass, S3 proxy counts wire GETs, HEADs and response bytes",
}
BASE = datetime(2026, 1, 1, tzinfo=timezone.utc)
IDENTITY = ("tenant_id", "project_id", "source_ns", "trace_id", "run_id")


def instant(at):
    return at.isoformat(timespec="seconds").replace("+00:00", "Z")


def seed():
    rng = random.Random(PROFILE["seed"])
    corpus, cases = [], {}
    for day, (name, (size, hits)) in enumerate(PROFILE["cells"].items()):
        begin = BASE + timedelta(days=day)
        population = []
        selected = set(rng.sample(range(size), hits))
        for i in range(size):
            run = f"{name}-{i:04}"
            population.append([run, run, rng.randrange(86400), i in selected])
        if name == "primary":
            # Newest 19 errors are distinct. Ranks 20/21 tie on time and run.
            for n, idx in enumerate(sorted(selected)):
                if n < 19:
                    population[idx][2] = 200 + n
                else:
                    population[idx][:3] = ["tie", "ab"[n-19], 100]
        winners = sorted((r for r in population if r[3]), key=lambda r: (-r[2], r[0], r[1]))[:20]
        cases[name] = {
            "start": instant(begin), "end": instant(begin + timedelta(days=1)),
            "eligible": size, "matches": hits,
            "identities": [["acme", "red", "native", trace, run] for run, trace, _, _ in winners],
        }
        if name == "primary":
            population.append(["hidden", "denied", 86399, True])
        corpus.extend((run, trace, instant(begin + timedelta(seconds=second)), failed)
                      for run, trace, second, failed in population)
    rng.shuffle(corpus)
    return corpus, cases


def publish(stack, label, rows):
    for offset in range(0, len(rows), 250):
        events = []
        for run, trace, at, failed in rows[offset:offset + 250]:
            events.extend([event(run, trace=trace, time=at),
                           event(run, "run.finished", trace=trace, time=at,
                                 status="error" if failed else "ok")])
        receipt = stack.send(0, batch(f"{label}-{offset}", events))
        assert receipt["event_count"] == len(events)
    return int(stack.project().strip().removeprefix("Published R"))


def flight(stack, cut, case, *flags):
    raw = check_output([BIN / "trajectory", "failed", "--release", f"R{cut}",
                        "--start", case["start"], "--end", case["end"], *flags],
                       env={**stack.env[0], "TRAJECTORY_API_TOKEN": TOKEN}, timeout=120)
    result = json.loads(raw)
    assert result["release"] == f"R{cut}"
    return result


def identities(rows):
    return [[row[column] for column in IDENTITY] for row in rows]


def reference(stack, cut, case):
    # Reverse the ID for this reference-only grant check to keep eligibility
    # independent of the run_id B-tree used by the candidate.
    where = (f"project_id='red' AND reverse(run_id) <> 'neddih' AND start_time >= TIMESTAMP '{case['start']}' "
             f"AND start_time < TIMESTAMP '{case['end']}'")
    counts = stack.sql(f"AT RELEASE 'R{cut}' SELECT count(*) AS eligible,"
                       f"count(*) FILTER (WHERE status='error') AS matches FROM runs WHERE {where}")
    assert counts == [{"eligible": case["eligible"], "matches": case["matches"]}], counts
    order = (f"FROM runs WHERE {where} AND status='error' "
             "ORDER BY start_time DESC NULLS LAST,run_id,tenant_id,project_id,source_ns,trace_id LIMIT 20")
    sql = f"SELECT {','.join(IDENTITY)},start_time {order}"
    rows = stack.sql(f"AT RELEASE 'R{cut}' {sql}")
    assert identities(rows) == case["identities"]
    assert flight(stack, cut, case, "--identities")["rows"] == rows
    http = stack.api("list", {"cuts": {stack.scopes[0]: cut}, "size": 20, "physical": True,
                              "filter": {"start": case["start"], "end": case["end"], "status": "error"}})
    assert identities(http["rows"]) == case["identities"]
    narrow = f"SELECT run_id,start_time {order}"
    plan = stack.sql(f"AT RELEASE 'R{cut}' EXPLAIN ANALYZE {narrow}")
    assert all("ScalarIndexQuery" not in row["plan"] for row in plan), plan
    return ([{k: row[k] for k in ("run_id", "start_time")} for row in rows],
            plan, f"AT RELEASE 'R{cut}' {narrow}")


def samples(stack, cut, case, expected, sql, repeats, counter=None):
    result = {arm: {"cold": [], "warm": []} for arm in ("indexed", "exhaustive")}
    for i in range(repeats):
        arms = list(result) if i % 2 == 0 else list(reversed(result))
        for arm in arms:
            stack.restart_query()
            for phase, records in result[arm].items():
                before = counter() if counter else {}
                if arm == "indexed":
                    page = flight(stack, cut, case, "--timing")
                else:
                    page = json.loads(check_output([BIN / "trajectory", "sql", sql, "--timing"],
                                      env={**stack.env[0], "TRAJECTORY_API_TOKEN": OPERATOR}, timeout=120))
                after = counter() if counter else {}
                assert page["release"] == f"R{cut}" and page["rows"] == expected
                if counter:
                    assert after["errors"] == before["errors"]
                    records.append({k: after[k] - before[k] for k in ("bytes", "gets", "heads")})
                else:
                    records.append({"ms": page["request_ms"]})
    return result


def fragment_metrics(plan):
    scans = []
    for line in plan.splitlines():
        if "LanceRead:" in line:
            scanned = int(re.search(r"fragments_scanned=(\d+)", line)[1])
            total = re.search(r"num_fragments=(\d+)", line)
            if total:
                available = int(total[1])
                scans.append({"fragments": available, "scanned": scanned, "skipped": available - scanned})
            else:
                # A late column fetch reports the fragments touched by its row-ID stream.
                # Its input has no independently enumerated fragment population.
                assert "source=stream(" in line, line
                scans.append({"source": "row stream", "scanned": scanned})
    assert scans
    return scans


def measure(stack, cut, name, case, pairs):
    expected, exhaustive, sql = reference(stack, cut, case)
    timing = samples(stack, cut, case, expected, sql, pairs)
    env = stack.env[0]
    endpoint = env["AWS_ENDPOINT_URL"]
    try:
        with query_meter(endpoint) as (proxy, counter):
            env["AWS_ENDPOINT_URL"] = proxy
            io = samples(stack, cut, case, expected, sql, pairs, counter)
    finally:
        env["AWS_ENDPOINT_URL"] = endpoint
    env["TRAJECTORY_MEASURE_RUN_SCAN"] = "1"
    try:
        stack.restart_query()
        assert flight(stack, cut, case)["rows"] == expected
        records = [json.loads(line.removeprefix("run_scan_metrics ")) for line in
                   (stack.path / "trajectory-query").read_text().splitlines() if line.startswith("run_scan_metrics ")]
        assert len(records) == 1 and records[0]["release"] == cut, records
        plan = records[0]["plan"]
        assert "status_order_key_btree" in plan and "ScalarIndexQuery" in plan and "fragments_scanned=" in plan, plan
    finally:
        del env["TRAJECTORY_MEASURE_RUN_SCAN"]
    raw, summary = {}, {}
    for arm, phases in timing.items():
        raw[arm], summary[arm] = {}, {}
        for phase, times in phases.items():
            values = [dict(t, **i) for t, i in zip(times, io[arm][phase], strict=True)]
            raw[arm][phase] = values
            summary[arm][phase] = {k: distribution([x[k] for x in values]) for k in values[0]}
    print(f"R{cut} {name} returned {len(expected)} rows,"
          f" cold P95 {summary['indexed']['cold']['bytes']['p95']} bytes", flush=True)
    return {"release": cut, "eligible": case["eligible"], "matches": case["matches"], "rows": expected,
            "selectivity": case["matches"] / case["eligible"], "identities": case["identities"],
            "samples": raw, "summary": summary, "executed_plan": plan, "exhaustive_plan": exhaustive,
            "fragment_scans": fragment_metrics(plan)}


def run(output):
    population, cases = seed()
    size = len(population)
    report = {"profile": PROFILE, "corpus_sha256": hashlib.sha256(json.dumps(population).encode()).hexdigest(),
              "history_rows": {}, "cells": {}}
    with scoped_stack() as stack:
        small = publish(stack, "eligible", population)
        report["history_rows"]["small"] = size
        large = small
        # Each append contributes a new fragment outside every measured window.
        for group in range(1, PROFILE["history_multiple"]):
            older = [(f"hist-{group}-{i}", f"h{group}-{i}", "2025-01-01T00:00:00Z", i % 100 == 0)
                     for i in range(size)]
            large = publish(stack, f"history-{group}", older)
        report["history_rows"]["large"] = size * PROFILE["history_multiple"]
        for label, cut in (("small", small), ("large", large)):
            report["cells"][label] = {}
            census = stack.sql(f"AT RELEASE 'R{cut}' SELECT count(*) AS n FROM runs")
            assert census == [{"n": report["history_rows"][label]}], census
            for name, case in cases.items():
                result = measure(stack, cut, name, case, PROFILE["cold_warm_pairs"])
                report["cells"][label][name] = result
                write_json(output, report)
    primary = [report["cells"][label]["primary"]["summary"]["indexed"]["cold"]["bytes"]["p95"]
               for label in ("small", "large")]
    assert primary[0] > 0, primary
    ratio = primary[1] / primary[0]
    report["primary_cold_p95_byte_ratio"] = ratio
    report["within_read_budget"] = ratio <= PROFILE["cold_primary_p95_byte_ratio_max"]
    write_json(output, report)
    assert report["within_read_budget"], f"ordered first-page read budget missed: {ratio:.3f}x"


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--output", type=Path, required=True)
    args = parser.parse_args()
    if not __debug__:
        parser.error("Stage F requires Python assertions")
    run(args.output)
