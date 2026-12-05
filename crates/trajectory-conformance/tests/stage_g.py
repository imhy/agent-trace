"""Independent expected answers for E9–E13 through public services."""

import argparse
import base64
import hashlib
import json
import math
import os
import sys
from stage_b import ROOT

sys.path.insert(0, str(ROOT / "dev"))
from check_minio import request as s3, require
from pathlib import Path
import random

from scoped_stack import SCOPES, batch, event, rejects, scoped_stack


def run(stack):
    red, blue, _ = SCOPES
    base = {"scope": red, "trace_id": "trace", "source_ns": "native", "run_id": "tie"}
    docs = {
        "tie": r'{"outp\u0075t":"err\u006fr"}',
        "split": '{"output":["er","ror"]}',
        "wrong": '{"metadata":"error","output":"ok"}',
        "hidden": '{"output":"error"}',
        "long": json.dumps({"output": "x" * 8192 + "error"}),
        "absent": '{"output":"ok"}',
    }
    for idx, scope in enumerate(SCOPES):
        rows = [
            event(
                "tie",
                document=docs["tie"] if idx == 0 else json.dumps({"output": scope}),
                cost_units=10,
                cost_currency="USD",
                cost_scale=0,
            )
        ]
        if idx == 0:
            rows.extend(
                event(name, document=raw) for name, raw in docs.items() if name != "tie"
            )
            for name, ns in [
                ("zero", 0),
                ("one", 1),
                ("boundary", 10000),
                ("moved", 10001),
            ]:
                rows.extend(
                    [
                        event(name),
                        event(
                            name,
                            "run.finished",
                            time=f"2026-01-01T00:00:00.{ns:09d}Z",
                            status="ok",
                        ),
                    ]
                )
        b = batch("B42", rows)
        receipt = stack.send(idx, b)
        assert stack.send(idx, b) == receipt
        assert "Published R1" in stack.project(idx)
    search = {"scope": red, "path": ["output"], "literal": "error", "release": 1}

    def expected(raw):
        v = json.loads(raw)["output"]
        return any("error" in s for s in (v if isinstance(v, list) else [v]))

    wanted = sorted(k for k, raw in docs.items() if k != "hidden" and expected(raw))
    hit = stack.api("search", search)
    assert [r["run_id"] for r in hit["ids"]] == wanted
    assert stack.api("search", {**search, "exhaustive": True})["ids"] == hit["ids"]
    assert hit["counters"]["byte_rejections"] and hit["counters"]["decoded"]
    rejects(stack.api, "search", {**search, "path": ["metadata"]})
    first = stack.api("list", {"size": 1})
    assert first["cuts"] == {red: 1, blue: 1}

    def cost(release, run="tie"):
        return stack.api("cost", {**base, "release": release, "run_id": run})

    assert cost(1)["cost"]["cost_units"] == 10 and cost(1)["hit"]
    correction = batch(
        "correct",
        [
            event(
                "tie",
                revision=1,
                document='{"output":"ok"}',
                cost_units=6,
                cost_currency="USD",
                cost_scale=0,
            ),
            event("new", time="2026-01-01T02:00:00Z"),
            event("moved", revision=1, time="2026-01-01T00:05:00Z"),
            event(
                "moved",
                "run.finished",
                revision=1,
                time="2026-01-01T00:05:00.001Z",
                status="ok",
            ),
        ],
    )
    assert stack.send(0, correction) == stack.send(0, correction)
    assert "Published R2" in stack.project()
    assert [
        r["run_id"] for r in stack.api("search", {**search, "release": 2})["ids"]
    ] == ["long"]
    assert stack.api("search", search)["ids"] == hit["ids"]
    assert "Published R3" in stack.project(compact=True)
    page = first
    ids = []
    while True:
        ids.extend(
            (r["run_id"], r["tenant_id"] + "/" + r["project_id"]) for r in page["rows"]
        )
        if not page["next_cursor"]:
            break
        page = stack.api("list", {"cursor": page["next_cursor"], "size": 1})
    assert ids == sorted(
        [
            (n, red)
            for n in (set(docs) | {"zero", "one", "boundary", "moved"}) - {"hidden"}
        ]
        + [("tie", blue)]
    )
    assert all(
        r["project_id"] == "red" for r in stack.api("list", {}, "red-only")["rows"]
    )
    for release, amount in [(2, 6), (1, 10), (2, 6)]:
        result = cost(release)
        sql = stack.sql(
            f"AT RELEASE 'R{release}' SELECT cost_units,cost_currency,cost_scale FROM runs WHERE run_id='tie'"
        )
        assert (
            result["cost"]
            == sql[0]
            == {"cost_units": amount, "cost_currency": "USD", "cost_scale": 0}
        )
        assert cost(release)["hit"]
    assert result["evictions"] > 0
    stack.restart_query()
    assert not cost(1)["hit"] and cost(2)["cost"]["cost_units"] == 6

    def quantiles(release, windows):
        got = stack.sql(
            f"AT RELEASE 'R{release}' SELECT * FROM latency_per_5m ORDER BY window_epoch_s"
        )
        assert len(got) == len(windows)
        for actual, values in zip(got, windows):
            assert actual["sample_count"] == len(values)
            bins = {}
            for n in values:
                key = (
                    str(math.ceil(math.log(n) / math.log(1.01 / 0.99)))
                    if n
                    else str(-(2**31))
                )
                bins[key] = bins.get(key, 0) + 1
            assert json.loads(actual["buckets"]) == bins
            for pct in [50, 95, 99]:
                x = sorted(values)[math.ceil(pct / 100 * len(values)) - 1]
                assert abs(actual[f"p{pct}_ns"] - x) <= 0.01 * x + 1e-12
        return got

    hist = [
        quantiles(1, [[0, 1, 10000, 10001]]),
        quantiles(2, [[0, 1, 10000], [1000000]]),
    ]
    del stack.grants[blue]
    stack.write_policy()
    rejects(stack.api, "list", {"cursor": first["next_cursor"], "size": 1})
    stack.grants[red]["hidden_runs"].append("tie")
    stack.write_policy()
    rejects(cost, 2)
    return {
        "E9": hit,
        "E10": {"rows": ids, "cuts": first["cuts"]},
        "E11": {"costs": [10, 6], "evictions": result["evictions"]},
        "E12": hist,
    }


def payload_fixture(stack):
    scope = SCOPES[0]
    prefix = random.Random(42).randbytes(64000)
    raw = prefix + b"END-OF-MANAGED-PAYLOAD"
    revs = []
    evidence = {}
    for mode in ["fastcdc", "whole"]:
        for subject in ["erase", "held"]:
            name = mode + "-" + subject
            desc = {
                "subject": name,
                "policy": "default",
                "kind": "prompt",
                "mode": mode,
            }
            body = {
                "descriptor": desc,
                "body": base64.b64encode(raw).decode(),
                "batch": batch(name, [event(name)]),
            }
            receipt = stack.send(0, body, True)
            assert receipt == stack.send(0, body, True)
            revs.append((name, mode))
    stack.project()
    for name, mode in revs:
        query = {
            "scope": scope,
            "source_ns": "native",
            "trace_id": "trace",
            "run_id": name,
        }
        admin = {"scope": scope, "policy": "default", "subject": name}
        first = stack.api("payload", query)
        read = {**query, "release": first["release"]}
        assert base64.b64decode(first["body"]) == raw
        stack.api("payload-admin", {**admin, "action": "compact"})
        assert stack.api("payload", read)["body"] == first["body"]
        if name.endswith("held"):
            stack.api("payload-admin", {**admin, "action": "hold"})
            rejects(stack.api, "payload-admin", {**admin, "action": "erase"})
        else:
            inv = stack.api("payload-admin", {**admin, "action": "inventory"})
            base = (
                os.environ.get("AWS_ENDPOINT_URL", "http://127.0.0.1:9000")
                + "/"
                + os.environ.get("TRAJECTORY_BUCKET", "trajectory")
                + "/"
            )
            backup = {
                key: require(s3("GET", base + key), 200).body for key in inv["packs"]
            }
            stack.api("payload-admin", {**admin, "action": "erase"})
            rejects(stack.api, "payload", read)
            assert not stack.api("payload-admin", {**admin, "action": "inventory"})[
                "packs"
            ]
            for key, encrypted in backup.items():
                require(s3("PUT", base + key, encrypted), 200)
            rejects(stack.api, "payload", read)
            stack.api("payload-admin", {**admin, "action": "erase"})
            assert not stack.api("payload-admin", {**admin, "action": "inventory"})[
                "packs"
            ]
        evidence[name] = {
            "reference": first["reference"],
            "io": first["io"],
            "release": first["release"],
        }
    stack.restart_query()
    for name, _ in revs:
        query = {
            "scope": scope,
            "source_ns": "native",
            "trace_id": "trace",
            "run_id": name,
            "release": evidence[name]["release"],
        }
        if name.endswith("held"):
            assert base64.b64decode(stack.api("payload", query)["body"]) == raw
        else:
            rejects(stack.api, "payload", query)
    assert len({v["reference"] for v in evidence.values()}) == 4
    return {"subjects": evidence, "sha256": hashlib.sha256(raw).hexdigest()}


if __name__ == "__main__":
    if not __debug__:
        raise SystemExit("fixture requires assertions")
    p = argparse.ArgumentParser()
    p.add_argument("--output", type=Path)
    args = p.parse_args()
    with scoped_stack() as stack:
        evidence = run(stack)
        evidence["E13"] = payload_fixture(stack)
    if args.output:
        args.output.write_text(json.dumps(evidence, indent=2) + "\n")
    print("Stage G scoped service fixtures passed E9–E13.")
