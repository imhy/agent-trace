"""Check existential witnesses against a nested-loop reference semijoin."""

import hashlib
import json
import resource
import os
import time
from pathlib import Path
from scoped_stack import SCOPES, batch, event, scoped_stack


def trial(s, scale=1):
    rows = []

    def add(run, trace, status, service, parent=None, thread="conversation"):
        rows.append(
            dict(
                run_id=run,
                trace_id=trace,
                status=status,
                service=service,
                parent=parent,
                thread=thread,
            )
        )

    for i in range(scale):
        trace = f"trace-{i}"
        add(f"root-{i}", trace, "ok", "root")
        add(f"failed-{i}", trace, "error", "A", f"root-{i}")
        add(f"succeeded-{i}", trace, "ok", "X", f"root-{i}")
    add("hidden", "trace-0", "error", "X", "root-0")
    add("outside", "outside", "ok", "outside", thread="other")

    def wire(row, revision=0):
        return event(
            row["run_id"],
            "run.finished",
            trace=row["trace_id"],
            status=row["status"],
            parent_run_id=row["parent"],
            thread_id=row["thread"],
            document=json.dumps({"service": row["service"]}),
            revision=revision,
        )

    s.send(0, batch("witnesses", [wire(row) for row in rows]))
    s.project()

    def clause(group, *tests):
        return {"scope": group, "predicates": [{"field": k, "eq": v} for k, v in tests]}

    failed = ("status", "error")
    at_x = ("document.service", "X")
    same = clause("trace", failed, at_x)
    split = [clause("trace", failed), clause("trace", at_x)]

    def oracle(entity, clauses, population):
        examined = 0
        visible = sorted(
            (r for r in population if r["run_id"] != "hidden"),
            key=lambda r: (r["trace_id"], r["run_id"]),
        )

        def group(r):
            return {
                "run": ("native", r["trace_id"], r["run_id"]),
                "trace": ("native", r["trace_id"]),
                "thread": (r["thread"],),
            }[entity]

        result = []
        for key in sorted({group(r) for r in visible}):
            members = [r for r in visible if group(r) == key]
            proofs = []
            for c in clauses:
                possible = []
                for candidate in visible:
                    examined += 1
                    for m in members:
                        applies = {
                            "self": m == candidate,
                            "root": m["trace_id"] == candidate["trace_id"]
                            and candidate["parent"] is None,
                            "trace": m["trace_id"] == candidate["trace_id"],
                            "thread": m["thread"] == candidate["thread"],
                        }[c["scope"]]
                        if applies and all(
                            candidate[p["field"].removeprefix("document.")] == p["eq"]
                            for p in c["predicates"]
                        ):
                            possible.append(candidate)
                            break
                if not possible:
                    break
                w = possible[0]
                proofs.append(
                    {
                        "source_ns": "native",
                        "trace_id": w["trace_id"],
                        "run_id": w["run_id"],
                    }
                )
            else:
                result.append({"id": list(key), "witnesses": proofs})
        return result, examined

    reference = []
    expected_digests = []
    latency = []
    scanned = []

    def check(entity, clauses, population, cut):
        begin = time.perf_counter_ns()
        actual = s.api(
            "witness",
            {"scope": SCOPES[0], "release": cut, "entity": entity, "clauses": clauses},
        )
        latency.append((time.perf_counter_ns() - begin) / 1e6)
        begin = time.perf_counter_ns()
        expected, examined = oracle(entity, clauses, population)
        reference.append(
            {"ms": (time.perf_counter_ns() - begin) / 1e6, "candidate_visits": examined}
        )
        assert actual["entities"] == expected
        expected_digests.append(
            hashlib.sha256(json.dumps(expected, sort_keys=True).encode()).hexdigest()
        )
        scanned.append(actual["scanned_rows"])
        return actual["entities"]

    assert not check("trace", [same], rows, 1)
    assert check("run", split, rows, 1)
    assert check("thread", [clause("thread", at_x)], rows, 1)
    assert check(
        "run",
        [clause("root", ("document.service", "root")), clause("self", failed)],
        rows,
        1,
    )
    for count in (63, 64, 65):
        check("trace", [split[0]] * count, rows, 1)
    updated = [
        dict(row, service="X") if row["run_id"] == "failed-0" else row for row in rows
    ]
    s.send(
        0,
        batch(
            "correction",
            [wire(next(r for r in updated if r["run_id"] == "failed-0"), 1)],
        ),
    )
    s.project()
    assert check("trace", [same], updated, 2)
    assert not check("trace", [same], rows, 1)
    entry = next(
        l
        for l in Path(f"/proc/{s.query.pid}/status").read_text().splitlines()
        if l.startswith("VmHWM:")
    )
    return {
        "requests": len(latency),
        "reference_semijoin": reference,
        "reference_process_peak_rss_kib": resource.getrusage(
            resource.RUSAGE_SELF
        ).ru_maxrss,
        "oracle_sha256": expected_digests,
        "client_ms": latency,
        "scanned_rows": scanned,
        "gateway_peak_rss_kib": int(entry.split()[1]),
        "runs": len(rows),
    }


def query_witnesses(s):
    scope = s.scopes[1]
    def node(run, service, status):
        return event(run, "run.finished", trace="T", parent_run_id="root", status=status,
                     document=json.dumps({"service": service}))
    s.send(1, batch("q04-members", [event("root", trace="T"), node("f", "Y", "error"),
                                    node("x", "X", "ok"), node("hidden", "X", "error")]))
    assert s.project(1).strip() == "Published R1"
    failure = {"field": "status", "eq": "error"}
    tool = {"field": "document.service", "eq": "X"}
    def clause(*tests):
        return {"scope": "trace", "predicates": tests}
    same = [clause(failure, tool)]
    split = [clause(failure), clause(tool)]
    cases = []
    def check(release, clauses, witnesses):
        query = dict(scope=scope, release=release, entity="trace", clauses=clauses)
        exact = s.api("witness", {**query, "physical": False})
        executed = s.api("witness", {**query, "physical": True})
        expected = [] if not witnesses else [{"id": ["native", "T"], "witnesses": [
            {"source_ns": "native", "trace_id": "T", "run_id": run} for run in witnesses]}]
        assert expected == executed["entities"] == exact["entities"]
        cases.append(dict(request=query, expected=expected, actual=executed["entities"], plan=executed["physical_plan"]))
    check(1, same, [])
    check(1, split, ["f", "x"])
    s.send(1, batch("q04-new-witness", [node("g", "X", "error")]))
    assert s.project(1).strip() == "Published R2"
    check(2, same, ["g"])
    assert s.project(1, compact=True).strip() == "Published R3"
    check(1, split, ["f", "x"])
    check(3, same, ["g"])
    s.grants[scope]["hidden_runs"].append("g")
    s.write_policy()
    check(2, same, [])
    return {"family": "Q04", "fixture": "stage_h.py", "scope": scope, "caller": "fixture-reader", "cases": cases}


if __name__ == "__main__":
    with scoped_stack() as s:
        scale = int(os.environ.get("WITNESS_SCALE", "1"))
        result = trial(s, scale)
        if scale == 1:
            result["Q04"] = query_witnesses(s)
        print(json.dumps(result))
