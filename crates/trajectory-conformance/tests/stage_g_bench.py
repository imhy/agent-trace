"""Score signed corrections, governed storage and journal evidence on the same candidate."""

import argparse
import base64
from datetime import datetime, timezone
import hashlib
import json
import math
import os
from pathlib import Path
import platform
import random
import subprocess
import time
import tomllib

from scoped_stack import SCOPES, batch, event, scoped_stack
from stage_b import ROOT
from stage_g import run, payload_fixture


def dist(samples):
    ordered = sorted(samples)
    return {
        f"p{q}": ordered[math.ceil(q * len(ordered) / 100) - 1] for q in (50, 95, 99)
    } | {"n": len(ordered)}


def cpu(pid):
    fields = Path(f"/proc/{pid}/stat").read_text().rsplit(")", 1)[1].split()
    return (int(fields[11]) + int(fields[12])) / os.sysconf("SC_CLK_TCK")


def storage_bench(s):
    rng = random.Random(42)
    prefix = rng.randbytes(128 * 1024)
    output = {}
    for corpus in ("repeated", "low_reuse"):
        bodies = [
            (prefix if corpus == "repeated" else rng.randbytes(len(prefix)))
            + rng.randbytes(4096)
            for _ in range(16)
        ]
        output[corpus] = {}
        for mode in ("whole", "fastcdc"):
            subject = corpus + "-" + mode
            admin = {"scope": SCOPES[0], "subject": subject, "policy": "bench"}
            write = []
            read = []
            gets = 0
            response_bytes = 0
            before = cpu(s.ingests[0].pid)
            for i, body in enumerate(bodies):
                name = f"{subject}-{i}"
                request = {
                    "batch": batch(name, [event(name)]),
                    "descriptor": {
                        "subject": subject,
                        "policy": "bench",
                        "kind": "prompt",
                        "mode": mode,
                    },
                    "body": base64.b64encode(body).decode(),
                }
                start = time.perf_counter_ns()
                s.send(0, request, True)
                write.append((time.perf_counter_ns() - start) / 1e6)
            write_cpu = cpu(s.ingests[0].pid) - before
            s.project()
            before = cpu(s.query.pid)
            for i, body in enumerate(bodies):
                req = {
                    "scope": SCOPES[0],
                    "run_id": f"{subject}-{i}",
                    "trace_id": "trace",
                    "source_ns": "native",
                }
                start = time.perf_counter_ns()
                result = s.api("payload", req)
                read.append((time.perf_counter_ns() - start) / 1e6)
                assert base64.b64decode(result["body"]) == body
                gets += result["io"]["gets"]
                response_bytes += result["io"]["bytes"]
            read_cpu = cpu(s.query.pid) - before
            inv = s.api("payload-admin", {**admin, "action": "inventory"})
            logical = sum(map(len, bodies))
            output[corpus][mode] = {
                "logical_bytes": logical,
                "stored_bytes": inv["stored_bytes"],
                "metadata_bytes": inv["metadata_bytes"],
                "pack_bytes": inv["pack_bytes"],
                "get_count": gets,
                "response_body_bytes": response_bytes,
                "ack_ms": dist(write),
                "read_ms": dist(read),
                "cpu_ms_per_mib": (write_cpu + read_cpu) * 1000 / (logical / 2**20),
            }
        output[corpus]["fraction_saved"] = (
            1
            - output[corpus]["fastcdc"]["stored_bytes"]
            / output[corpus]["whole"]["stored_bytes"]
        )
    return output


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--out", type=Path, required=True)
    parser.add_argument("--measurement", type=Path, required=True)
    args = parser.parse_args()
    args.out.parent.mkdir(exist_ok=True, parents=True)
    lock = (ROOT / "Cargo.lock").read_bytes()
    report = {
        "utc": datetime.now(timezone.utc).isoformat(),
        "commit": os.environ.get("MVP_CANDIDATE_COMMIT") or subprocess.check_output(
            ["git", "rev-parse", "HEAD"], text=True
        ).strip(),
        "lock_sha256": hashlib.sha256(lock).hexdigest(),
        "seed": 42,
        "kernel": platform.release(),
        "versions": {
            p["name"]: p["version"]
            for p in tomllib.loads(lock.decode())["package"]
            if p["name"] in ("lance", "fastcdc", "flate2", "arrow-array")
        },
        "checks": {},
    }
    with scoped_stack() as s:
        report["checks"].update(run(s))
        report["checks"]["E13"] = payload_fixture(s)
        report["checks"]["E13"]["benchmarks"] = storage_bench(s)
    bench = subprocess.check_output(
        [
            "cargo",
            "run",
            "--locked",
            "-q",
            "-p",
            "trajectory-writer",
            "--example",
            "latency_benchmark",
        ],
        text=True,
    )
    report["latency_benchmark"] = json.loads(bench)
    probe = subprocess.check_output(["make", "test-stage-d"], text=True)
    report["checks"]["E14"] = {"probe": probe, "segment": "pending"}
    args.out.write_text(json.dumps(report, indent=2) + "\n")
    proc = subprocess.run(["make", "bench-stage-f", "STAGE_E_SECONDS=1800"])
    result = json.loads((args.measurement / "results.json").read_bytes())
    scale = json.loads((args.measurement / "stage-f-scale.json").read_bytes())
    passed = (
        proc.returncode == 0
        and result["verified_events"] == 1800000
        and result["acknowledged_batches"] == 18000
        and scale["history_multiplier"] >= 10
        and scale["trace_page_p95_ratio_within_2x"]
        and scale["f1_pass"]
    )
    report["checks"]["E14"].update(
        segment="passed" if passed else "failed",
        ack_ms=result["ack_ms"],
        host=result["host"],
        scale=scale,
        verified_events=result["verified_events"],
        batches=result["acknowledged_batches"],
        visibility=result["publication"]["ack_to_sealed_ms"],
        measurement=str(args.measurement),
    )
    args.out.write_text(json.dumps(report, indent=2) + "\n")
    if not passed:
        raise SystemExit("E14 missed a required local benchmark condition")


if __name__ == "__main__":
    if not __debug__:
        raise SystemExit("benchmark requires assertions")
    main()
