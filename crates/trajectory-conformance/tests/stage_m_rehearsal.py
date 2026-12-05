"""Reconcile two independent tenant producers against pinned public reads after writer loss."""

from datetime import datetime
import json
import os
from pathlib import Path
import sqlite3
import subprocess
import sys
import time
from urllib.request import Request, urlopen

from scoped_stack import OPERATOR, TOKEN, scoped_stack
from stage_b import BIN, ROOT, ready, service, sql_admin

TOOLS = Path(__file__).resolve().parents[1] / "tools"
sys.path.insert(0, str(TOOLS))
from load_driver import audit, canonical, check_census, sha
from verify_load import verify as verify_ranges

SCOPES = ["tenant-a/red", "tenant-b/red", "tenant-a/private"]
WASM = ROOT / "viewer/wasm/target/wasm32-unknown-unknown/release/trajectory_viewer.wasm"


def arrow(s, req):
    request = Request(
        "http://" + s.http + "/v1/trace/arrow",
        data=canonical(req),
        headers={
            "Content-Type": "application/json",
            "Authorization": "Bearer " + TOKEN,
        },
    )
    with urlopen(request, timeout=10) as reply:
        payload = reply.read()
        assert (
            0 < len(payload) <= 2**20
            and int(reply.headers["x-release"]) == req["release"]
        )
        assert reply.headers.get_content_type() == "application/vnd.apache.arrow.stream"
    # Decode the service response rather than borrowing the service's run or SQL oracle.
    js = """const fs=require('fs');(async()=>{const {instance}=await WebAssembly.instantiate(fs.readFileSync(process.argv[1]));
    const w=instance.exports,b=fs.readFileSync(0),p=w.buffer(b.length);new Uint8Array(w.memory.buffer,p,b.length).set(b);
    if(w.ingest())throw Error('invalid Arrow');w.layout();let a=[];for(let i=0;i<w.count();i++){const p=w.inspect(i);
    a.push(JSON.parse(new TextDecoder().decode(new Uint8Array(w.memory.buffer,p,w.output_len()))));}console.log(JSON.stringify(a));})();"""
    return json.loads(
        subprocess.check_output(["node", "-e", js, str(WASM)], input=payload)
    )


def verify(s, i, cut, ledger):
    scope = SCOPES[i]
    prefix = f"AT RELEASE 'R{cut}' SELECT "
    raw = s.sql(prefix + "* FROM raw_receipts", i)
    facts = s.sql(prefix + "* FROM events", i)
    records = [json.loads(line) for line in ledger.read_text().splitlines()]
    offers = {r["body"]["batch_token"]: r for r in records if r["kind"] == "offer"}
    failures = [(r["token"], r.get("errors")) for r in records if r.get("failed")]
    if failures:
        raise AssertionError(
            f"{scope}: {len(failures)} unacknowledged batches; first failure {failures[0]}"
        )
    receipts = {r["token"]: r["receipt"] for r in records if r["kind"] == "outcome"}
    source = {}
    expected_raw = {}
    starts = {}
    errors = set()
    for token, offer in offers.items():
        rec = receipts[token]
        for j, e in enumerate(offer["body"]["events"]):
            key = e["event_id"]
            assert key not in source
            source[key] = e
            expected_raw[key] = (
                e["trace_id"],
                token,
                rec["incarnation"],
                rec["partition"],
                rec["batch_seq"],
                j,
                "scopes/" + scope + "/segments/" + offer["digest"],
            )
            if e["kind"] == "run.started":
                starts[e["run_id"]] = (
                    datetime.fromisoformat(e["event_time"]),
                    e["trace_id"],
                )
            if e.get("status") == "error":
                errors.add(e["run_id"])
    keys = (
        "trace_id",
        "batch_token",
        "incarnation",
        "partition",
        "batch_seq",
        "ordinal",
        "evidence_ref",
    )
    assert (
        len(raw) == len(expected_raw)
        and {r["event_id"]: tuple(r[k] for k in keys) for r in raw} == expected_raw
    )
    measured = {}
    for row in facts:
        assert (
            row["source_ns"] == "native"
            and row["revision"] == 0
            and row["project_id"] == scope.split("/")[1]
        )
        e = {k: row[k] for k in ("event_id", "run_id", "trace_id", "kind")}
        if row.get("status") is not None:
            e["status"] = row["status"]
        e["event_time"] = datetime.fromisoformat(row["event_time"]).isoformat()
        assert e["event_id"] not in measured
        measured[e["event_id"]] = e
    assert measured == source
    hot = []
    ranked = sorted(starts, key=lambda run: (-starts[run][0].timestamp(), run))
    for run in ranked:
        trace = starts[run][1]
        if trace not in hot:
            hot.append(trace)
        if len(hot) == 50:
            break
    timings = {}

    def timed(name, fn, *args):
        t = time.perf_counter_ns()
        res = fn(*args)
        timings[name] = (time.perf_counter_ns() - t) / 1e6
        return res

    req = {"scope": scope, "release": cut}
    latest = timed("latest_50", s.api, "latest-traces", req)
    assert (
        latest["release"] == cut
        and [row["trace_id"] for row in latest["traces"]] == hot
    )
    found = timed(
        "indexed_status",
        s.api,
        "status",
        {**req, "start": "2026-01-01T00:00:00Z", "end": "2026-01-02T00:00:00Z"},
    )
    assert (
        found["release"] == cut
        and [r["run_id"] for r in found["rows"]]
        == [k for k in ranked if k in errors][:20]
    )
    nodes = timed(
        "arrow_with_decode", arrow, s, {**req, "trace_id": hot[0], "page_size": 100}
    )
    assert sorted(n["id"] for n in nodes) == sorted(
        r for r in ranked if starts[r][1] == hot[0]
    )
    assert all(n["tenant_id"] + "/" + n["project_id"] == scope for n in nodes)
    return {
        "count": len(measured),
        "bytes": sum(len(canonical(e)) for e in measured.values()),
        "receipt_oracle_sha256": sha(canonical(expected_raw)),
        "cut": cut,
        "core_ms": timings,
        "status_matches": len(found["rows"]),
        "hot_traces": len(hot),
    }


def run(out):
    out.mkdir(parents=True, exist_ok=False)
    ledgers = [out / f"producer-{i}.jsonl" for i in range(2)]
    with scoped_stack(SCOPES) as s:

        def spawn(name, i):
            return s.processes.enter_context(
                service("trajectory-" + name, s.env[i], s.resources[i][1])
            )

        ready(spawn("query", 1), s.env[1]["TRAJECTORY_FLIGHT_ADDR"])
        writers = [spawn("writer", i) for i in range(2)]
        start = time.time_ns() + 10**9
        with s.processes:
            p = []
            for i, path in enumerate(ledgers):
                cmd = [
                    sys.executable,
                    str(TOOLS / "load_driver.py"),
                    "produce",
                    "--url",
                    s.env[i]["TRAJECTORY_INGEST_URL"],
                    "--scope",
                    SCOPES[i],
                    "--ledger",
                    str(path),
                    "--start-ns",
                    str(start),
                    "--rate",
                    "1200",
                    "--seconds",
                    "4",
                ]
                p.append(
                    s.processes.enter_context(
                        subprocess.Popen(
                            cmd, env={**s.env[i], "TRAJECTORY_API_TOKEN": TOKEN}
                        )
                    )
                )
            time.sleep(max(0, (start + 1500000000 - time.time_ns()) / 1e9))
            assert all(proc.poll() is None for proc in p)
            writers[0].kill()
            assert writers[0].wait(timeout=10) == -9
            writers[0] = spawn("writer", 0)
            for proc in p:
                assert proc.wait(timeout=45) == 0
            finish = time.monotonic()
            cuts = []
            for i in range(2):
                sql = "SELECT id FROM release WHERE input_cut=ARRAY(SELECT next_batch FROM source_head ORDER BY partition) ORDER BY id DESC LIMIT 1"
                while not (value := sql_admin(s.env[i]["DATABASE_URL"], sql)):
                    if time.monotonic() - finish > 120 or writers[i].poll() is not None:
                        raise RuntimeError("writer failed to drain")
                    time.sleep(0.25)
                cuts.append(int(value))
            drain = time.monotonic() - finish
            findings = [verify(s, i, cut, ledgers[i]) for i, cut in enumerate(cuts)]
            actual = audit(ledgers, out / "census.sqlite")
            for i, cut in enumerate(cuts):
                findings[i]["range_verification"] = verify_ranges(
                    out / "census.sqlite",
                    SCOPES[i],
                    cut,
                    BIN / "trajectory",
                    {**s.env[i], "TRAJECTORY_API_TOKEN": OPERATOR},
                    32,
                )
    size = sum(r["bytes"] for r in findings)
    expected = {
        "distinct_events": sum(r["count"] for r in findings),
        "event_bytes": size,
        "logical_bytes": size,
        "blob_bytes": 0,
    }
    check_census(expected, actual)
    assert actual["distinct_events"] == 9600 and actual["failed_batches"] == 0
    assert all(row["events_by_hour"].get(0, 0) > 0 for row in actual["throughput"])
    try:
        check_census({**expected, "logical_bytes": size + 1}, actual)
    except ValueError:
        pass
    else:
        raise AssertionError("incorrect census accepted")
    duplicate = out / "duplicate.jsonl"
    rows = ledgers[0].read_text().splitlines()
    duplicate.write_text(
        "\n".join(rows + [next(r for r in rows if json.loads(r)["kind"] == "outcome")])
        + "\n"
    )
    try:
        audit([duplicate], out / "invalid.sqlite")
    except sqlite3.IntegrityError:
        pass
    else:
        raise AssertionError("duplicate receipt accepted")
    return {
        "tenants": findings,
        "census": actual,
        "drain_seconds": drain,
        "writer_restart": True,
        "duplicate_receipt_rejected": True,
        "incorrect_census_rejected": True,
        "ledgers": {str(p): sha(p.read_bytes()) for p in ledgers},
    }


if __name__ == "__main__":
    print(json.dumps(run(Path(sys.argv[1]))))
