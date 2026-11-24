"""Match the producer ledger to sealed data and measure the two public investigation pages."""

from bisect import bisect_right
from contextlib import ExitStack
from datetime import timedelta
import hashlib
import json
import math
import os
from pathlib import Path
import shutil
import platform
import subprocess
import time
import tomllib

from stage_b import BIN, ROOT, sql_admin
from stage_e import BASE, BATCH, Services, cli, write_json
from stage_e_meter import query_meter


def distribution(values):
    ordered = sorted(values)
    def quantile(p):
        return round(ordered[max(0, math.ceil(len(ordered)*p)-1)], 3)
    return {"n": len(ordered), "p50": quantile(.5), "p95": quantile(.95),
            "p99": quantile(.99), "max": quantile(1)}


def ledger_index(file):
    offsets, acks = {}, {}
    retries = 0
    while True:
        offset = file.tell()
        line = file.readline()
        if not line:
            break
        event = json.loads(line)
        token = event["token"]
        if event["kind"] == "send":
            assert token not in offsets
            offsets[token] = offset
        elif event["kind"] == "receipt":
            assert token in offsets and token not in acks
            acks[token] = event
        else:
            retries += 1
    assert offsets.keys() == acks.keys()
    return offsets, acks, retries


def publication_metrics(url, load, acks, output):
    sql = """SELECT id, input_cut[1], input_cut[2],
             (extract(epoch from pg_xact_commit_timestamp(xmin))*1000000000)::bigint
             FROM release ORDER BY id"""
    history = [tuple(map(int, line.split("|"))) for line in sql_admin(url, sql).splitlines()]
    write_json(output / "release-timeline.json",
               [{"release": r[0], "next_batch_exclusive": list(r[1:3]), "commit_ns": r[3]} for r in history])
    cuts = [[r[partition+1] for r in history] for partition in (0, 1)]
    for positions in cuts:
        assert positions == sorted(positions)
    delays, visible_ids = [], {}
    for token, event in acks.items():
        rec = event["receipt"]
        idx = bisect_right(cuts[rec["partition"]], rec["batch_seq"])
        if idx == len(history):
            raise RuntimeError(f"{token} has not reached a sealed release")
        release, _, _, visible_ns = history[idx]
        visible_ids[token] = release
        delays.append(max(0, visible_ns-event["ack_ns"]) / 1e6)
    start, end = load["start_ns"], load["end_ns"]
    published = sum(start <= row[3] < end for row in history)
    registered = int(sql_admin(url, f"""SELECT count(*) FROM receipt_batch
        WHERE (extract(epoch from pg_xact_commit_timestamp(xmin))*1000000000) >= {start}
          AND (extract(epoch from pg_xact_commit_timestamp(xmin))*1000000000) < {end}"""))
    seconds = load["seconds"]
    return ({"ack_to_sealed_ms": distribution(delays), "batches_visible_within_5s": sum(d <= 5000 for d in delays),
             "releases_during_load": published,
             "total_releases_including_demo_and_drain": len(history),
             "drain_after_end_s": round(max(0, history[-1][3]-end)/1e9, 3),
             "receipt_registration_commits": registered,
             "receipt_registration_commits_per_s": round(registered/seconds, 4),
             "release_commits_per_s": round(published/seconds, 4),
             "pg_all_database_commits_delta": load["database_commits"],
             "pg_all_database_commits_per_s": round(load["database_commits"]/seconds, 4)},
            history[-1][0], visible_ids)


def verify_ledger(env, release, file, offsets, acks):
    """Read every sealed ordinal and check it against the exact submitted bytes and coordinates."""
    seen = set()
    verified = 0
    for partition in (0, 1):
        high = max(a["receipt"]["batch_seq"] for a in acks.values() if a["receipt"]["partition"] == partition)
        for start in range(1, high+1, 1000):
            stmt = f"""AT RELEASE 'R{release}' SELECT batch_token, incarnation, partition, batch_seq,
                 evidence_ref, array_agg(concat(CAST(ordinal AS VARCHAR), ':', trace_id, '/', event_id)
                 ORDER BY ordinal) AS identities FROM raw_receipts WHERE partition={partition}
                 AND batch_seq BETWEEN {start} AND {start+999} AND batch_token LIKE 'load-%'
                 GROUP BY batch_token, incarnation, partition, batch_seq, evidence_ref"""
            result = cli(env, "sql", stmt)
            assert result["release"] == f"R{release}"
            for row in result["rows"]:
                token = row["batch_token"]
                assert token not in seen
                seen.add(token)
                file.seek(offsets[token])
                send = json.loads(file.readline())
                payload = json.loads(send["body"])
                assert send["token"] == payload["batch_token"] == token
                assert row["evidence_ref"] == "segments/" + hashlib.sha256(send["body"].encode()).hexdigest()
                rec = acks[token]["receipt"]
                assert all(row[k] == rec[k] for k in ("partition", "incarnation", "batch_seq"))
                assert rec["partition"] == payload["partition"] and rec["ordinal"] == 0
                assert len(payload["events"]) == rec["event_count"] == BATCH
                ids = [f"{i}:{e['trace_id']}/{e['event_id']}" for i, e in enumerate(payload["events"])]
                assert row["identities"] == ids, token
                verified += len(ids)
    assert seen == offsets.keys()
    return verified


def check_visibility(env, visible_ids):
    # Confirm first-eligible release selection through the public SQL interface at five load offsets.
    samples = sorted({(len(visible_ids)-1)*i//4 for i in range(5)})
    for index in samples:
        rid = visible_ids[f"load-{index}"]
        run_id = f"generated-run-{index*(BATCH//4)}"
        for release, present in [(rid-1, False), (rid, True)]:
            statement = f"AT RELEASE 'R{release}' SELECT run_id FROM runs WHERE run_id='{run_id}'"
            assert cli(env, "sql", statement)["rows"] == ([{"run_id": run_id}] if present else [])
    return len(samples)


def pages(env, release, load, output, counters=None):
    label = f"R{release}"
    queries = {"failed_runs": ["failed", "--release", label, "--start", BASE.isoformat(),
                               "--end", (BASE + timedelta(seconds=load["seconds"])).isoformat()],
               "trace_page": ["trace", "tr7", "--release", label, "--page-size", "2"]}
    samples = {name: [] for name in queries}
    for i in range(21):
        for name in (list(queries) if i % 2 == 0 else list(reversed(queries))):
            before = counters() if counters else {}
            start = time.perf_counter_ns()
            result = cli(env, *queries[name])
            elapsed = (time.perf_counter_ns()-start)/1e6
            after = counters() if counters else {}
            assert result["release"] == label
            if name == "failed_runs":
                assert [r["run_id"] for r in result["rows"]] == load["latest_failed_run_ids"]
            else:
                root, attempt = result["nodes"]
                assert (root["id"], root["failed_attempts"], attempt["id"], attempt["status"]) == ("p7", 1, "a1", "timeout")
                assert result["next_cursor"]
            sample = {k: after[k]-before[k] for k in before}
            assert not sample.get("errors", 0)
            samples[name].append({"latency_ms": elapsed, **sample})
    metrics = ("bytes", "gets", "heads") if counters else ("latency_ms",)
    write_json(output / ("query-io.json" if counters else "query-latency.json"), samples)
    return {name: {"first": {k: rows[0][k] for k in metrics}, "subsequent": {
            k: distribution([r[k] for r in rows[1:]]) for k in metrics}} for name, rows in samples.items()}


def environment(output, load):
    def field(path, key):
        for line in Path(path).read_text().splitlines():
            name, _, value = line.partition(":")
            if name.strip() == key:
                return value.strip()

    def command(*args):
        return subprocess.check_output(args, text=True).strip()

    lock = (ROOT / "Cargo.lock").read_bytes()
    packages = tomllib.loads(lock.decode())["package"]
    device = command("findmnt", "-no", "SOURCE", "-T", str(output))
    model = Path("/sys/class/block", Path(device).name, "device/model")
    minio = os.environ.get("STAGE_E_MINIO_VERSION")
    if not minio and shutil.which("minio"):
        minio = command("minio", "--version").splitlines()[0]
    hashes = {}
    for name in ("trajectory-ingest", "trajectory-writer", "trajectory-query", "trajectory"):
        with (BIN / name).open("rb") as binary:
            hashes[name] = hashlib.file_digest(binary, "sha256").hexdigest()
    return {"architecture": load["architecture"], "kernel": load["kernel"], "postgres": load["database_version"],
            "cpu": field("/proc/cpuinfo", "model name"), "available_logical_cpus": len(os.sched_getaffinity(0)),
            "memory": field("/proc/meminfo", "MemTotal"), "output_device": device,
            "output_filesystem": command("findmnt", "-no", "FSTYPE", "-T", str(output)),
            "disk_model": model.read_text().strip() if model.is_file() else None,
            "python": platform.python_version(), "rust": command("rustc", "--version") if shutil.which("rustc") else None,
            "minio": minio, "cargo_profile_directory": BIN.name,
            "checkout_commit": command("git", "-C", str(ROOT), "rev-parse", "HEAD"),
            "runtime_environment": {k: os.environ.get(k) for k in ("TOKIO_WORKER_THREADS", "MALLOC_ARENA_MAX")},
            "cargo_lock_sha256": hashlib.sha256(lock).hexdigest(), "binary_sha256": hashes,
            "locked_versions": {p["name"]: p["version"] for p in packages
                                if p["name"] in ("lance", "datafusion", "arrow-array")}}


def collect(output, env):
    load = json.loads((output / "load.json").read_text())
    url = env["DATABASE_URL"]
    with (output / "producer.jsonl").open("rb") as file, ExitStack() as stack:
        offsets, acks, retries = ledger_index(file)
        assert len(acks) == load["batches"]
        metrics, release, visible_ids = publication_metrics(url, load, acks, output)
        with ExitStack() as direct:
            Services(env, output, direct).start("query")
            query = pages(env, release, load, output)
            print("Direct query timings complete. Checking the producer ledger.", flush=True)
            verified = verify_ledger(env, release, file, offsets, acks)
            n = check_visibility(env, visible_ids)
        endpoint, counters = stack.enter_context(query_meter(env.get("AWS_ENDPOINT_URL", "http://127.0.0.1:9000")))
        Services(env, output, stack).start("query", AWS_ENDPOINT_URL=endpoint)
        metered = pages(env, release, load, output, counters)
        for name in query:
            for phase in ("first", "subsequent"):
                query[name][phase].update(metered[name][phase])
    result = {"journal": "segment", "seed": load["seed"], "seconds": load["seconds"],
              "start_utc_ns": load["start_ns"], "end_utc_ns": load["end_ns"],
              "target_events_per_s": load["events_per_second"], "events_per_batch": BATCH,
              "acknowledged_batches": len(acks), "verified_events": verified,
              "events_acknowledged_within_window": sum(a["receipt"]["event_count"] for a in acks.values()
                                                        if load["start_ns"] <= a["ack_ns"] < load["end_ns"]),
              "failed_http_or_unknown_attempts_retried": retries, "restart_ms": load["ingest_restart_ms"],
              "ack_ms": distribution([a["latency_ms"] for a in acks.values()]),
              "launch_lag_ms": distribution([a["launch_lag_ms"] for a in acks.values()]),
              "final_release": f"R{release}", "first_visible_release_sql_checks": n,
              "demo": load["demo"], "publication": metrics, "queries": query,
              "host": environment(output, load)}
    result["evidence"] = {}
    for name in ("producer.jsonl", "load.json", "release-timeline.json", "query-latency.json", "query-io.json"):
        path = output / name
        with path.open("rb") as artifact:
            result["evidence"][name] = {"bytes": path.stat().st_size,
                                        "sha256": hashlib.file_digest(artifact, "sha256").hexdigest()}
    write_json(output / "results.json", result)
    print(f"Verified {verified:,} events at R{release}. Results: {output/'results.json'}", flush=True)
