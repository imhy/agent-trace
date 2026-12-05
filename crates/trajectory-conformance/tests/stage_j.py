"""Exercise live opt-in probes against an independently instrumented subprocess tree."""

import json
import os
from pathlib import Path
import subprocess
import sys
import time
from scoped_stack import SCOPES, TOKEN, batch, event, scoped_stack
from stage_b import ROOT

# Absolute budgets for the short fixture, including scheduler/timestamp uncertainty.
MAX_WORKLOAD_CPU_INCREASE_MS = 100
MAX_FIRST_DATA_DIFFERENCE_MS = 25
IMAGE = "agent-trace-capture:local"
WORKLOAD = "/workspace/crates/trajectory-conformance/tests/capture_workload.py"


def trial(s, repeats=1):
    s.send(0, batch("sdk-parent", [event("sdk-parent", trace="capture")]))
    docker = [
        "docker",
        "run",
        "--rm",
        "--network=host",
        "--pid=host",
        "--cap-drop=ALL",
        "--cap-add=BPF",
        "--cap-add=PERFMON",
        "--cap-add=DAC_READ_SEARCH",
        "--cap-add=SETUID",
        "--cap-add=SETGID",
        "--ulimit",
        "memlock=-1",
        "--mount",
        "type=bind,src=/sys/kernel/tracing,dst=/sys/kernel/tracing,readonly",
        "--mount",
        "type=bind,src=/sys/kernel/btf,dst=/sys/kernel/btf,readonly",
        "--mount",
        f"type=bind,src={ROOT},dst=/workspace,readonly",
        "--mount",
        f"type=bind,src={s.path},dst=/results",
        "--env",
        "TRAJECTORY_API_TOKEN",
        IMAGE,
        "python3",
    ]
    results = []
    for i in range(repeats):
        env = {**os.environ, "TRAJECTORY_API_TOKEN": TOKEN}
        uid, gid = os.getuid(), os.getgid()
        subprocess.run(
            [
                "docker",
                "run",
                "--rm",
                "--user",
                f"{uid}:{gid}",
                "--cap-drop=ALL",
                "--mount",
                f"type=bind,src={ROOT},dst=/workspace,readonly",
                "--mount",
                f"type=bind,src={s.path},dst=/results",
                IMAGE,
                "python3",
                WORKLOAD,
                "/results/off.json",
            ],
            check=True,
        )
        control = json.loads((s.path / "off.json").read_text())
        # This sibling lives throughout the capture and must never be attached to the SDK parent.
        unrelated = subprocess.Popen(["sleep", "120"])
        begin = time.perf_counter_ns()
        try:
            subprocess.run(
                [
                    *docker,
                    "tools/capture/collect.py",
                    "--trace",
                    "capture",
                    "--parent-span",
                    "sdk-parent",
                    "--ingest",
                    s.env[0]["TRAJECTORY_INGEST_URL"],
                    "--output",
                    "/results/capture.json",
                    "--recv-fd",
                    "81",
                    "--uid",
                    str(uid),
                    "--gid",
                    str(gid),
                    "--",
                    "python3",
                    WORKLOAD,
                    "/results/on.json",
                ],
                env=env,
                check=True,
            )
        finally:
            unrelated.terminate()
            unrelated.wait()
        elapsed = (time.perf_counter_ns() - begin) / 1e6
        ledger = json.loads((s.path / "on.json").read_text())
        report = json.loads((s.path / "capture.json").read_text())
        starts = [r for r in report["observations"] if r[0] == "F"]
        exits = [r[2] for r in report["observations"] if r[0] == "X"]
        assert (
            report["command_status"] == report["lost"] == 0
            and report["root_pid"] == ledger["root"]
        )
        assert sorted(r[3] for r in starts) == sorted(ledger["children"])
        assert all(r[2] == ledger["root"] for r in starts) and sorted(exits) == sorted(
            [*ledger["children"], ledger["root"]]
        )
        assert unrelated.pid not in exits
        [reading] = [r[1] for r in report["observations"] if r[0] == "D"]
        delta = abs(reading - ledger["first_data"]) / 1e6
        overhead = ledger["workload_cpu_ms"] - control["workload_cpu_ms"]
        assert (
            delta <= MAX_FIRST_DATA_DIFFERENCE_MS
            and reading < ledger["first_sdk_token"]
        )
        assert overhead <= MAX_WORKLOAD_CPU_INCREASE_MS
        s.project()
        rows = s.sql(
            "SELECT run_id,parent_run_id,status FROM runs WHERE trace_id='capture'"
        )
        children = [r for r in rows if "/child/" in r["run_id"]]
        assert len(children) == 2 * (i + 1) and all(
            r["parent_run_id"] == "sdk-parent" and r["status"] == "exited"
            for r in children
        )
        results.append(
            {
                "kernel": report["kernel"],
                "probe": report["probe_version"],
                "capabilities": report["capabilities"],
                "children": len(starts),
                "dropped": report["lost"],
                "misattributions": 0,
                "transport_delta_ms": delta,
                "cpu_on_ms": ledger["workload_cpu_ms"],
                "cpu_off_ms": control["workload_cpu_ms"],
                "total_launch_capture_admit_ms": elapsed,
            }
        )
    return results


if __name__ == "__main__":
    with scoped_stack() as s:
        print(json.dumps(trial(s, int(os.environ.get("CAPTURE_REPEATS", "1")))))
