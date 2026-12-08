"""An independent reader samples pinned answers while the scored producer is active."""

import argparse
import json
import random
import time
from contextlib import ExitStack
from datetime import timedelta
from pathlib import Path
from threading import Event

from stage_b import sql_admin
from stage_e import BASE, BATCH, Services, cli, local_env, write_json
from stage_e_report import distribution, ledger_index


SAMPLES_PER_QUERY = 24
MEDIAN_TARGET_MS = {"full_tree_ms": 75, "failed_runs_ms": 65}


def full_tree(env, trace, release, page_size=2):
    size = str(page_size)
    page = cli(env, "trace", trace, "--release", release, "--page-size", size)
    if release == "LIVE":
        release = page["release"]
        assert release.startswith("L") and release[1:].isdecimal(), release
    nodes = []
    while True:
        assert page["release"] == release
        nodes.extend(page["nodes"])
        if not page.get("next_cursor"):
            return nodes
        page = cli(env, "trace", trace, "--cursor", page["next_cursor"], "--page-size", size)


def observe(output, seconds, seed, stop):
    env = local_env()
    ledger = output / "producer.jsonl"
    first_ack = None
    while not stop.is_set() and first_ack is None:
        if ledger.exists():
            with ledger.open("rb") as f:
                for line in f:
                    if b'"kind": "receipt"' in line and line.endswith(b"\n"):
                        first_ack = json.loads(line)["ack_ns"] / 1e9
                        break
        if first_ack is None:
            stop.wait(0.1)
    if stop.is_set():
        return
    rng = random.Random(seed)
    observations = []
    with ExitStack() as stack:
        for i in range(SAMPLES_PER_QUERY):
            # The full trial takes one sample every ten seconds from minutes 13 to 17.
            due = first_ack + seconds * (13 / 30 + i / 180)
            if stop.wait(max(0, due - time.time())):
                return
            if i == 0:
                Services(env, output, stack).start("query")
            rid, p0, p1 = map(
                int,
                sql_admin(
                    env["DATABASE_URL"],
                    "SELECT id,input_cut[1],input_cut[2] FROM release ORDER BY id DESC LIMIT 1",
                ).split("|"),
            )
            label = f"R{rid}"
            j = rng.randrange(max(1, (min(p0, p1) - 3) * (BATCH // 4)))
            trace, run = (
                ("tr7", "p7") if i % 4 == 0 else (f"generated-trace-{j}", f"generated-run-{j}")
            )
            start_ns = time.time_ns()
            begin = time.perf_counter_ns()
            nodes = full_tree(env, trace, label)
            tree_end = time.perf_counter_ns()
            single = cli(env, "run", trace, run, "--release", label)
            run_end = time.perf_counter_ns()
            failed = cli(
                env,
                "failed",
                "--release",
                label,
                "--start",
                BASE.isoformat(),
                "--end",
                (BASE + timedelta(seconds=seconds)).isoformat(),
            )
            finish = time.perf_counter_ns()
            assert single["release"] == failed["release"] == label
            assert single["node"] == nodes[0]
            ids = ["p7", "a1", "a2"] if trace == "tr7" else [run, f"generated-attempt-{j}"]
            assert [n["id"] for n in nodes] == ids
            observations.append(
                {
                    "release": rid,
                    "cut": [p0, p1],
                    "trace": trace,
                    "start_ns": start_ns,
                    "full_tree_ms": (tree_end - begin) / 1e6,
                    "single_run_ms": (run_end - tree_end) / 1e6,
                    "failed_runs_ms": (finish - run_end) / 1e6,
                    "failed_ids": [r["run_id"] for r in failed["rows"]],
                }
            )
    write_json(output / "live-queries.json", observations)


def verify(output, load, history):
    samples = json.loads((output / "live-queries.json").read_bytes())
    assert len(samples) == SAMPLES_PER_QUERY
    cuts = {row["release"]: row["next_batch_exclusive"] for row in history}
    midpoint = (load["start_ns"] + load["end_ns"]) // 2
    assert samples[0]["start_ns"] < midpoint < samples[-1]["start_ns"]
    with (output / "producer.jsonl").open("rb") as ledger:
        offsets, receipts, _ = ledger_index(ledger)
        tokens = sorted(receipts, key=lambda token: int(token.removeprefix("load-")), reverse=True)
        for row in samples:
            assert load["start_ns"] <= row["start_ns"] < load["end_ns"]
            assert row["cut"] == cuts[row["release"]]
            expected = []
            for token in tokens:
                receipt = receipts[token]["receipt"]
                if receipt["batch_seq"] >= row["cut"][receipt["partition"]]:
                    continue
                ledger.seek(offsets[token])
                events = json.loads(json.loads(ledger.readline())["body"])["events"]
                expected.extend(
                    e["run_id"]
                    for e in reversed(events)
                    if e["kind"] == "run.finished" and e["status"] == "error"
                )
                if len(expected) >= 20:
                    break
            assert row["failed_ids"] == expected[:20], row["release"]
    return {
        k: distribution([r[k] for r in samples])
        for k in ("full_tree_ms", "single_run_ms", "failed_runs_ms")
    }


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--output", type=Path, required=True)
    parser.add_argument("--seconds", type=int, default=1800)
    parser.add_argument("--seed", type=int, default=42)
    args = parser.parse_args()
    observe(args.output, args.seconds, args.seed, Event())
