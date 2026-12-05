"""Verify a partitioned producer census at a release through an independent Flight client."""

import argparse
from datetime import datetime
import hashlib
import json
import os
from pathlib import Path
import sqlite3
import subprocess
from load_driver import canonical, sha


def verify(database, scope, cut, cli, env=None, range_size=32):
    if cut < 1 or range_size < 1:
        raise ValueError("invalid release or range size")
    root = "" if scope == "default/trajectory" else "scopes/" + scope + "/"

    def select(columns, table, p, lo, hi):
        sql = f"AT RELEASE 'R{cut}' SELECT {columns} FROM {table} WHERE partition={int(p)} AND batch_seq BETWEEN {int(lo)} AND {int(hi)} AND source_ns='native'"
        result = json.loads(
            subprocess.check_output([cli, "sql", sql], env=env, timeout=300)
        )
        if result["release"] != f"R{cut}":
            raise ValueError("wrong release")
        return result["rows"]

    verified = 0
    event_bytes = 0
    oracle = hashlib.sha256()
    with sqlite3.connect(f"file:{Path(database).resolve()}?mode=ro", uri=True) as db:
        partitions = list(
            db.execute(
                "SELECT p,MIN(seq),MAX(seq) FROM receipts WHERE scope=? GROUP BY p ORDER BY p",
                (scope,),
            )
        )
        if not partitions:
            raise ValueError("no receipts for scope")
        for p, first, last in partitions:
            for lo in range(first, last + 1, range_size):
                hi = lo + range_size - 1
                receipts = db.execute(
                    "SELECT token,inc,seq,body FROM receipts JOIN offers USING(scope,token) WHERE scope=? AND p=? AND seq BETWEEN ? AND ? ORDER BY seq",
                    (scope, p, lo, hi),
                )
                expected = {}
                coords = set()
                for token, inc, seq, data in receipts:
                    coords.add((inc, seq))
                    ref = root + "segments/" + sha(data)
                    for ordinal, e in enumerate(json.loads(data)["events"]):
                        key = (inc, seq, ordinal)
                        expected[key] = (token, ref, e)
                        oracle.update(
                            canonical([scope, p, *key, token, ref, e["event_id"]])
                            + b"\n"
                        )
                if not expected:
                    continue
                raw = select(
                    "incarnation,batch_seq,ordinal,batch_token,trace_id,event_id,evidence_ref",
                    "raw_receipts",
                    p,
                    lo,
                    hi,
                )
                facts = select(
                    "incarnation,batch_seq,ordinal,event_id,run_id,trace_id,kind,status,event_time,revision",
                    "events",
                    p,
                    lo,
                    hi,
                )

                def indexed(rows):
                    result = {}
                    for row in rows:
                        coord = (row["incarnation"], row["batch_seq"])
                        if coord not in coords:
                            continue
                        key = (*coord, row["ordinal"])
                        if key in result:
                            raise ValueError("duplicated committed coordinate")
                        result[key] = row
                    if result.keys() != expected.keys():
                        raise ValueError("missing or additional committed event")
                    return result

                raw = indexed(raw)
                facts = indexed(facts)
                for key, (token, ref, e) in expected.items():
                    r = raw[key]
                    if (
                        r["batch_token"],
                        r["evidence_ref"],
                        r["trace_id"],
                        r["event_id"],
                    ) != (token, ref, e["trace_id"], e["event_id"]):
                        raise ValueError("raw receipt mismatch")
                    f = facts[key]
                    projected = {
                        k: f[k] for k in ("event_id", "run_id", "trace_id", "kind")
                    }
                    if f.get("status") is not None:
                        projected["status"] = f["status"]
                    projected["event_time"] = datetime.fromisoformat(
                        f["event_time"]
                    ).isoformat()
                    if f["revision"] != 0 or projected != e:
                        raise ValueError("winning event mismatch")
                    verified += 1
                    event_bytes += len(canonical(projected))
        total = db.execute(
            "SELECT COUNT(*),SUM(bytes) FROM events WHERE scope=?", (scope,)
        ).fetchone()
        if total != (verified, event_bytes):
            raise ValueError("committed byte census mismatch")
    return {
        "scope": scope,
        "release": cut,
        "events": verified,
        "event_bytes": event_bytes,
        "oracle_sha256": oracle.hexdigest(),
        "batch_range_size": range_size,
    }


if __name__ == "__main__":
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--scope", required=True)
    p.add_argument("--release", type=int, required=True)
    p.add_argument("--database", required=True, type=Path)
    p.add_argument("--cli", default="trajectory")
    p.add_argument("--batch-range", type=int, default=32)
    a = p.parse_args()
    print(
        json.dumps(
            verify(a.database, a.scope, a.release, a.cli, os.environ, a.batch_range)
        )
    )
