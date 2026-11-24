"""Time the public segment-journal demo on a dedicated empty PostgreSQL database and bucket."""

import argparse
from concurrent.futures import ThreadPoolExecutor, wait
from contextlib import ExitStack
from datetime import datetime, timedelta, timezone
import hashlib
import json
import os
from pathlib import Path
import platform
import random
import subprocess
import threading
import time
from urllib.request import Request

from stage_b import BIN, SUITE, free_address, ready, sql_admin
from generate import PARCEL, trace_events
from producer import record, submit


BASE = datetime(2026, 11, 20, 12, tzinfo=timezone.utc)
RATE = 1000
BATCH = 100


def write_json(path, data):
    temp = path.with_suffix(".tmp")
    temp.write_text(json.dumps(data, indent=2) + "\n")
    temp.replace(path)


def cli(env, *args):
    output = subprocess.check_output([BIN / "trajectory", *args], env=env, timeout=300)
    return json.loads(output)


class Services:
    def __init__(self, env, directory, stack):
        self.env, self.directory, self.stack = env, directory, stack

    def start(self, role, **settings):
        log = self.stack.enter_context((self.directory / (role + ".log")).open("a"))
        env = {**self.env, **settings}
        proc = subprocess.Popen([BIN / ("trajectory-" + role)], env=env, stdout=log, stderr=log)
        self.stack.callback(self.stop, proc)
        if role != "writer":
            ready(proc, env["TRAJECTORY_INGEST_ADDR" if role == "ingest" else "TRAJECTORY_FLIGHT_ADDR"])
        return proc

    @staticmethod
    def stop(proc):
        if proc.poll() is None:
            proc.terminate()
            proc.wait(timeout=30)

    def takeover(self, ingest):
        begin = time.perf_counter_ns()
        ingest.kill()
        assert ingest.wait(timeout=15) == -9
        self.start("ingest")
        return (time.perf_counter_ns() - begin) / 1e6


def local_env():
    ingest, flight = free_address(), free_address()
    while ingest == flight:
        flight = free_address()
    return dict(os.environ, TRAJECTORY_INGEST_ADDR=ingest, TRAJECTORY_FLIGHT_ADDR=flight,
                TRAJECTORY_INGEST_URL="http://" + ingest, TRAJECTORY_FLIGHT_URL="http://" + flight)


def demo(env):
    parcel = json.loads(PARCEL.read_text())["batches"]

    def send(token):
        data = json.dumps({"batch_token": token, **parcel[token]}).encode()
        result = native(env, data)
        assert result["kind"] == "receipt", result
        return result["receipt"]

    def wait_release(failures):
        deadline = time.monotonic() + 60
        while time.monotonic() < deadline:
            if sql_admin(env["DATABASE_URL"], "SELECT current_id FROM release_head") != "0":
                tree = cli(env, "trace", "tr7")
                if tree["nodes"] and tree["nodes"][0]["failed_attempts"] == failures:
                    return tree["release"]
            time.sleep(0.1)
        raise TimeoutError("parcel was not published")

    first = send("B42")
    assert send("B42") == first
    cli(env, "send", "otlp-json", SUITE / "fixtures/otlp.json")
    old = wait_release(0)
    assert [n["id"] for n in cli(env, "trace", "tr7", "--release", old)["nodes"]] == ["p7", "a1", "a2"]
    deadline = time.monotonic() + 60
    while not cli(env, "failed", "--start", "2026-11-20T00:00:00Z", "--end", "2026-11-21T00:00:00Z")["rows"]:
        if time.monotonic() >= deadline:
            raise TimeoutError("OTLP failed run was not published")
        time.sleep(0.1)
    send("B43")
    new = wait_release(1)
    assert new != old and cli(env, "trace", "tr7", "--release", old)["nodes"][0]["failed_attempts"] == 0
    return {"before_late_event": old, "after_late_event": new, "stable_receipt": first}


def native(env, data):
    return submit(Request(env["TRAJECTORY_INGEST_URL"] + "/v1/batches", data=data, headers={
        "Content-Type": "application/json", "Authorization": "Bearer " + env.get("TRAJECTORY_API_TOKEN", "trajectory-local")}))


def load(env, output, seconds, seed, services, ingest, writer):
    rng = random.Random(seed)
    total = seconds * RATE // BATCH
    latest_errors = []
    send_lock = threading.Lock()
    start = time.monotonic_ns() + 200_000_000
    start_wall = time.time_ns() + (start - time.monotonic_ns())
    duration_ns = seconds * 10**9
    with (output / "producer.jsonl").open("x") as ledger, ThreadPoolExecutor(max_workers=8) as pool:
        def save(**fields):
            with send_lock:
                record(ledger, **fields)

        def send(number, data, scheduled):
            token = f"load-{number}"
            save(kind="send", token=token, body=data.decode(), sha256=hashlib.sha256(data).hexdigest())
            begin = time.monotonic_ns()
            for attempt in range(1, 6):
                outcome = native(env, data)
                end = time.monotonic_ns()
                ack_wall = time.time_ns()
                save(token=token, attempt=attempt, ack_ns=ack_wall, latency_ms=(end-begin)/1e6,
                     launch_lag_ms=(begin-scheduled)/1e6, **outcome)
                if outcome["kind"] == "receipt":
                    receipt = outcome["receipt"]
                    assert receipt["event_count"] == BATCH and receipt["partition"] == number % 2
                    return
                if outcome["kind"] == "http_error" and outcome["http_status"] < 500:
                    break
                time.sleep(0.05 * attempt)
            raise RuntimeError((token, outcome))

        pending = set()
        for i in range(total):
            if writer.poll() is not None:
                raise RuntimeError(f"writer exited during load: {writer.returncode}")
            events = []
            for j in range(i * (BATCH//4), (i+1) * (BATCH//4)):
                trace = trace_events(j, rng, BASE + timedelta(milliseconds=4*j))
                events.extend(trace)
                if trace[-1]["status"] == "error":
                    latest_errors.append(trace[-1]["run_id"])
                    latest_errors = latest_errors[-20:]
            data = json.dumps({"batch_token": f"load-{i}", "partition": i % 2,
                               "events": events}, separators=(",", ":")).encode()
            due = start + i * (10**9 * BATCH // RATE)
            time.sleep(max(0, (due - time.monotonic_ns())/1e9))
            if i == total // 2:
                restart = pool.submit(services.takeover, ingest)
            pending.add(pool.submit(send, i, data, due))
            if (i+1) % 100 == 0:
                if i >= total // 2 and restart.done():
                    restart.result()
                done, pending = wait(pending, timeout=0)
                for future in done:
                    future.result()
            if (i+1) % 600 == 0:
                print(f"Offered {(i+1)*BATCH:,} / {total*BATCH:,} events", flush=True)
        for f in pending:
            f.result()
        time.sleep(max(0, (start + duration_ns - time.monotonic_ns())/1e9))
        restart_ms = restart.result()
    return {"start_ns": start_wall, "end_ns": start_wall + duration_ns, "seconds": seconds, "seed": seed,
            "events_per_second": RATE, "events_per_batch": BATCH, "batches": total,
            "latest_failed_run_ids": list(reversed(latest_errors)), "ingest_restart_ms": restart_ms}


def commits(url):
    return int(sql_admin(url, "SELECT xact_commit FROM pg_stat_database WHERE datname=current_database()"))


def run(output, seconds, seed, concurrent_reads=False):
    env = local_env()
    url = env["DATABASE_URL"]
    if sql_admin(url, "SELECT to_regclass('release_head') IS NULL") != "t":
        raise ValueError("Stage E needs a fresh dedicated database; results use its complete release history")
    if sql_admin(url, "SHOW track_commit_timestamp") != "on":
        raise ValueError("Enable PostgreSQL track_commit_timestamp to time when each release became visible")
    output.mkdir(parents=True, exist_ok=False)
    with ExitStack() as stack:
        services = Services(env, output, stack)
        ingest = services.start("ingest")
        writer = services.start("writer")
        services.start("query")
        warmup = demo(env)
        print("Parcel retry, OTLP and late-event demo passed. Starting paced load.", flush=True)
        if concurrent_reads:
            from stage_f_live import observe
            observer_pool = stack.enter_context(ThreadPoolExecutor(max_workers=1))
            stop_observer = threading.Event()
            stack.callback(stop_observer.set)
            observation = observer_pool.submit(observe, output, seconds, seed, stop_observer)
        before = commits(url)
        workload = load(env, output, seconds, seed, services, ingest, writer)
        if concurrent_reads:
            observation.result()
        workload.update(demo=warmup, database_commits=commits(url)-before,
                        database_version=sql_admin(url, "SHOW server_version"),
                        kernel=platform.release(), architecture=platform.machine())
        write_json(output / "load.json", workload)
        print("All load requests acknowledged. Waiting for final publication.", flush=True)
        deadline = time.monotonic() + 3600
        while time.monotonic() < deadline:
            if writer.poll() is not None:
                raise RuntimeError(f"writer exited during drain: {writer.returncode}")
            if sql_admin(url, "SELECT input_cut=ARRAY(SELECT next_batch FROM source_head ORDER BY partition) "
                         "FROM release ORDER BY id DESC LIMIT 1") == "t":
                break
            time.sleep(1)
        else:
            raise TimeoutError("writer did not drain")
    from stage_e_report import collect
    collect(output, env)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--output", type=Path, required=True)
    parser.add_argument("--seconds", type=int, default=1800)
    parser.add_argument("--seed", type=int, default=42)
    parser.add_argument("--concurrent-reads", action="store_true", help="sample Stage F investigation queries during load")
    parser.add_argument("--collect", action="store_true", help="repeat verification and queries on a completed load")
    args = parser.parse_args()
    if not __debug__:
        parser.error('Stage E requires Python assertions for conformance checks')
    if args.collect:
        from stage_e_report import collect
        collect(args.output, local_env())
    else:
        if args.seconds < 1:
            parser.error("--seconds must be positive")
        run(args.output, args.seconds, args.seed, args.concurrent_reads)
