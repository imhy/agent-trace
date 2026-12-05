"""Held-out failure traces with frozen pairwise grouping thresholds."""

import itertools
import json
import os
import time
from scoped_stack import SCOPES, batch, event, scoped_stack

# Both causes emit an indistinguishable gateway error. The retry path differs.
MAX_FALSE_GROUP_RATE = 0.0
MAX_MISSED_GROUP_RATE = 0.0


def trial(s, per_cause=3):
    request = {"scope": SCOPES[0], "release": 1}
    rows = []
    labels = {}
    for cause, trial_no in itertools.product(("chain", "siblings"), range(per_cause)):
        trace = f"{cause}-{trial_no}"
        root = trace + "-root"
        left = trace + "-left"
        right = trace + "-right"
        labels[root] = cause
        children = [
            event(left, "run.finished", trace=trace, status="ok", parent_run_id=root),
            event(
                right,
                "run.finished",
                trace=trace,
                status="ok",
                parent_run_id=left if cause == "chain" else root,
            ),
        ]
        rows.append(
            event(
                root,
                "run.finished",
                trace=trace,
                status="error",
                document=json.dumps({"error": "gateway upstream deadline exceeded"}),
            )
        )
        rows.extend(children if trial_no % 2 == 0 else reversed(children))
    rows.append(
        event(
            "hidden",
            "run.finished",
            trace="private",
            status="error",
            document='{"error":"gateway upstream deadline exceeded"}',
        )
    )
    s.send(0, batch("labeled", rows))
    s.project()
    results = {}

    def assignments(groups):
        return {r["run_id"]: g["id"] for g in groups for r in g["runs"]}

    for method in ["embedding", "structural"]:
        s.restart_query()
        start = time.perf_counter_ns()
        out = s.api("groups", {**request, "method": method})
        elapsed = (time.perf_counter_ns() - start) / 1e6
        groups = out["groups"]
        ids = assignments(groups)
        assert ids.keys() == labels.keys() and all(
            g["count"] == len(g["runs"]) for g in groups
        )
        false = missed = negative = positive = 0
        for a, b in itertools.combinations(labels, 2):
            equal = labels[a] == labels[b]
            grouped = ids[a] == ids[b]
            positive += int(equal)
            negative += int(not equal)
            false += int(grouped and not equal)
            missed += int(equal and not grouped)
        solved = false == missed == 0
        results[method] = {
            "false_group_rate": false / max(1, negative),
            "missed_group_rate": missed / max(1, positive),
            "assignment_ms": elapsed,
            "automated_diagnosis_ms": (time.perf_counter_ns() - start) / 1e6
            if solved
            else None,
            "correct_diagnosis": solved,
            "group_count": len(groups),
            "model": out["model"],
            "fingerprint": out["fingerprint"],
        }
        if method == "structural":
            assert results[method]["false_group_rate"] <= MAX_FALSE_GROUP_RATE
            assert results[method]["missed_group_rate"] <= MAX_MISSED_GROUP_RATE
            s.restart_query()
            assert assignments(s.api("groups", request)["groups"]) == ids
    assert (
        results["embedding"]["false_group_rate"]
        > results["structural"]["false_group_rate"]
    )
    target = next(iter(labels))
    original = next(r for r in rows if r["run_id"] == target)
    s.send(0, batch("fix", [{**original, "revision": 1, "status": "ok"}]))
    s.project()
    assert target not in assignments(
        s.api("groups", {**request, "release": 2})["groups"]
    )
    assert target in assignments(s.api("groups", request)["groups"])
    s.grants[SCOPES[0]]["hidden_runs"].append(target)
    s.write_policy()
    assert target not in assignments(s.api("groups", request)["groups"])
    return results


if __name__ == "__main__":
    with scoped_stack() as s:
        print(json.dumps(trial(s, int(os.environ.get("GROUPING_PER_CAUSE", "3")))))
