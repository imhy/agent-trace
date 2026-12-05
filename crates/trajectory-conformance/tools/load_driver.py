"""Partitioned open-loop native producers and an independent durable byte/receipt census."""

import argparse
from concurrent.futures import ThreadPoolExecutor, wait, FIRST_COMPLETED
from datetime import datetime, timezone, timedelta
import hashlib
import json
import os
from pathlib import Path
import sqlite3
import time
from urllib.request import Request, urlopen


def canonical(value):
    return json.dumps(
        value, sort_keys=True, ensure_ascii=False, separators=(",", ":")
    ).encode()


def sha(data):
    return hashlib.sha256(data).hexdigest()


def generated(sequence, shard, shards, runs, seed):
    events = []
    for j in range(runs):
        i = (sequence * runs + j) * shards + shard
        run = f"run-{seed}-{i:09}"
        trace = f"trace-{seed}-{i // 4:09}"
        stamp = datetime(2026, 1, 1, tzinfo=timezone.utc) + timedelta(milliseconds=i)
        for k, kind in enumerate(("run.started", "run.finished")):
            row = {
                "run_id": run,
                "trace_id": trace,
                "event_id": f"{run}/{k}",
                "kind": kind,
                "event_time": (stamp + timedelta(microseconds=k)).isoformat(),
            }
            if k:
                row["status"] = "error" if i % 100 == 0 else "ok"
            events.append(row)
    return {
        "batch_token": f"driver-{seed}-{shard}-{sequence}",
        "partition": sequence % 2,
        "events": events,
    }


def produce(args):
    if (
        min(
            args.runs,
            args.shards,
            args.rate,
            args.seconds,
            args.workers,
            args.max_pending,
        )
        < 1
        or not 0 <= args.shard < args.shards
    ):
        raise ValueError("invalid load manifest")
    interval = 2 * args.runs / args.rate
    batches = int(args.seconds / interval)
    if batches < 1:
        raise ValueError("window shorter than one batch")
    token = os.environ["TRAJECTORY_API_TOKEN"]

    def submit(data):
        errors = []
        for _ in range(2):
            try:
                request = Request(
                    args.url.rstrip("/") + "/v1/batches",
                    data=data,
                    headers={
                        "Authorization": "Bearer " + token,
                        "Content-Type": "application/json",
                    },
                )
                with urlopen(request, timeout=args.timeout) as reply:
                    receipt = json.load(reply)
                return {
                    "receipt": receipt,
                    "acked_ns": time.time_ns(),
                    "errors": errors,
                }
            except OSError as exc:
                errors.append(str(exc))
        return {"errors": errors, "failed": True}

    start = time.monotonic() + (args.start_ns - time.time_ns()) / 1e9
    with (
        args.ledger.open("x", buffering=1) as ledger,
        ThreadPoolExecutor(args.workers) as workers,
    ):

        def save(obj):
            ledger.write(json.dumps(obj, separators=(",", ":")) + "\n")

        save(
            {
                "kind": "window",
                "scope": args.scope,
                "shard": args.shard,
                "shards": args.shards,
                "seed": args.seed,
                "start_ns": args.start_ns,
                "end_ns": args.start_ns + args.seconds * 10**9,
                "rate": args.rate,
                "workers": args.workers,
                "max_pending": args.max_pending,
                "batches": batches,
            }
        )
        pending = {}

        def complete(done):
            for task in done:
                save({"kind": "outcome", "token": pending.pop(task), **task.result()})

        for serial in range(batches):
            deadline = start + serial * interval
            while pending and (left := deadline - time.monotonic()) > 0:
                done, _ = wait(pending, timeout=left, return_when=FIRST_COMPLETED)
                complete(done)
            time.sleep(max(0, deadline - time.monotonic()))
            body = generated(serial, args.shard, args.shards, args.runs, args.seed)
            buf = canonical(body)
            save(
                {
                    "kind": "offer",
                    "body": body,
                    "digest": sha(buf),
                    "offered_ns": time.time_ns(),
                }
            )
            complete([task for task in pending if task.done()])
            if len(pending) >= args.max_pending:
                save(
                    {
                        "kind": "outcome",
                        "token": body["batch_token"],
                        "failed": True,
                        "errors": ["producer queue full"],
                    }
                )
            else:
                pending[workers.submit(submit, buf)] = body["batch_token"]
        while pending:
            complete(wait(pending, return_when=FIRST_COMPLETED)[0])


def audit(ledgers, db):
    # Store keys on disk so the census can consume multiple independently produced ledger files.
    with sqlite3.connect(db) as conn:
        conn.executescript("""CREATE TABLE offers(scope TEXT,token TEXT,body BLOB,PRIMARY KEY(scope,token));
        CREATE TABLE outcomes(scope TEXT,token TEXT,PRIMARY KEY(scope,token));
        CREATE TABLE receipts(scope TEXT,token TEXT,inc TEXT,p INTEGER,seq INTEGER,ack_ns INTEGER,
            PRIMARY KEY(scope,token), UNIQUE(scope,inc,p,seq));
        CREATE TABLE events(scope TEXT,trace TEXT,id TEXT,bytes INTEGER,digest TEXT,PRIMARY KEY(scope,trace,id));
        CREATE TABLE blobs(scope TEXT,domain TEXT,id TEXT,length INTEGER,PRIMARY KEY(scope,domain,id));""")
        throughput = []
        failed = 0
        for path in ledgers:
            with Path(path).open() as stream:
                window = json.loads(next(stream))
                scope = window["scope"]
                buckets = {}
                seconds = {}
                issued = 0
                settled = 0
                retried = 0
                after_window = 0
                for line in stream:
                    row = json.loads(line)
                    if row["kind"] == "offer":
                        body = row["body"]
                        data = canonical(body)
                        if sha(data) != row["digest"]:
                            raise ValueError("producer digest mismatch")
                        conn.execute(
                            "INSERT INTO offers VALUES(?,?,?)",
                            (scope, body["batch_token"], data),
                        )
                        issued += 1
                    elif row["kind"] == "outcome":
                        conn.execute(
                            "INSERT INTO outcomes VALUES(?,?)", (scope, row["token"])
                        )
                        if not conn.execute(
                            "SELECT 1 FROM offers WHERE scope=? AND token=?",
                            (scope, row["token"]),
                        ).fetchone():
                            raise ValueError("unoffered outcome")
                        settled += 1
                        retried += int(bool(row.get("errors")))
                        if row.get("failed"):
                            failed += 1
                            continue
                        rec = row["receipt"]
                        token = row["token"]
                        ack = row["acked_ns"]
                        conn.execute(
                            "INSERT INTO receipts VALUES(?,?,?,?,?,?)",
                            (
                                scope,
                                token,
                                rec["incarnation"],
                                rec["partition"],
                                rec["batch_seq"],
                                ack,
                            ),
                        )
                        data = conn.execute(
                            "SELECT body FROM offers WHERE scope=? AND token=?",
                            (scope, token),
                        ).fetchone()
                        if data is None:
                            raise ValueError("receipt without an offer")
                        body = json.loads(data[0])
                        events = body["events"]
                        if (
                            rec["partition"] != body["partition"]
                            or rec["ordinal"] != 0
                            or rec["event_count"] != len(events)
                        ):
                            raise ValueError("receipt coordinate mismatch")
                        for event in events:
                            data = canonical(event)
                            conn.execute(
                                "INSERT INTO events VALUES(?,?,?,?,?)",
                                (
                                    scope,
                                    event["trace_id"],
                                    event["event_id"],
                                    len(data),
                                    sha(data),
                                ),
                            )
                        if window["start_ns"] <= ack < window["end_ns"]:
                            second = (ack - window["start_ns"]) // 10**9
                            seconds[second] = seconds.get(second, 0) + len(events)
                            hour = (ack - window["start_ns"]) // (3600 * 10**9)
                            buckets[hour] = buckets.get(hour, 0) + len(events)
                        else:
                            after_window += len(events)
                    elif row["kind"] == "blob":
                        existing = conn.execute(
                            "SELECT length FROM blobs WHERE scope=? AND domain=? AND id=?",
                            (scope, row["domain"], row["id"]),
                        ).fetchone()
                        if row["length"] < 0 or (
                            existing and existing[0] != row["length"]
                        ):
                            raise ValueError("inconsistent blob census")
                        conn.execute(
                            "INSERT OR IGNORE INTO blobs VALUES(?,?,?,?)",
                            (scope, row["domain"], row["id"], row["length"]),
                        )
                    else:
                        raise ValueError("unexpected ledger record")
                if issued != settled or issued != window["batches"]:
                    raise ValueError("incomplete producer window")
                throughput.append(
                    {
                        "scope": scope,
                        "shard": window["shard"],
                        "events_by_hour": buckets,
                        "events_by_second": seconds,
                        "offered_batches": issued,
                        "settled_batches": settled,
                        "batches_with_errors": retried,
                        "outside_window_events": after_window,
                        "window_seconds": (window["end_ns"] - window["start_ns"]) / 1e9,
                    }
                )
        count, events = conn.execute(
            "SELECT count(*),coalesce(sum(bytes),0) FROM events"
        ).fetchone()
        blobs = conn.execute("SELECT coalesce(sum(length),0) FROM blobs").fetchone()[0]
        return {
            "distinct_events": count,
            "event_bytes": events,
            "blob_bytes": blobs,
            "logical_bytes": events + blobs,
            "failed_batches": failed,
            "throughput": throughput,
        }


def check_census(expected, actual):
    for k in ("distinct_events", "event_bytes", "blob_bytes", "logical_bytes"):
        if actual[k] != expected[k]:
            raise ValueError(f"{k} census mismatch")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    commands = parser.add_subparsers(dest="cmd", required=True)
    p = commands.add_parser("produce")
    p.add_argument("--url", required=True)
    p.add_argument("--scope", required=True)
    p.add_argument("--ledger", type=Path, required=True)
    p.add_argument("--start-ns", type=int, required=True)
    for name, value in [
        ("runs", 20),
        ("shard", 0),
        ("shards", 1),
        ("rate", 200),
        ("seconds", 4),
        ("seed", 42),
        ("workers", 8),
        ("max-pending", 128),
        ("timeout", 20),
    ]:
        p.add_argument("--" + name, type=int, default=value)
    p = commands.add_parser("audit")
    p.add_argument("--database", required=True)
    p.add_argument("--expected", type=Path)
    p.add_argument("ledgers", nargs="+", type=Path)
    args = parser.parse_args()
    if args.cmd == "produce":
        produce(args)
    else:
        report = audit(args.ledgers, args.database)
        if args.expected:
            check_census(json.loads(args.expected.read_text()), report)
        print(json.dumps(report))


if __name__ == "__main__":
    main()
