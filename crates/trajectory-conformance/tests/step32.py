"""Exercise the replicated journal against the public ingest and projection services."""
import base64
from concurrent.futures import ThreadPoolExecutor
from contextlib import ExitStack
import json
import os
from pathlib import Path
import subprocess
from tempfile import TemporaryDirectory
from unittest.mock import patch
from urllib.error import HTTPError
from urllib.request import Request, urlopen

from scoped_stack import Rejected, batch, event, scoped_stack
from stage_b import BIN, free_address, ready, service, sql_admin
from stage_m_recovery import paused


def stop(process):
    process.terminate()
    process.wait(timeout=10)


def smoke():
    with TemporaryDirectory() as tmp, ExitStack() as stack:
        nodes = [free_address() for _ in range(3)]
        assert len(set(nodes)) == 3
        env = dict(TRAJECTORY_JOURNAL="nvme", TRAJECTORY_WAL_TOKEN="fixture-replica",
                   TRAJECTORY_WAL_REPLICAS=",".join("http://" + n for n in nodes))
        stack.enter_context(patch.dict(os.environ, env))
        roots = [Path(tmp) / str(i) for i in range(3)]

        def start(i):
            roots[i].mkdir(exist_ok=True)
            proc = stack.enter_context(service("trajectory-wal-replica",
                dict(os.environ, TRAJECTORY_WAL_DIR=str(roots[i]), TRAJECTORY_WAL_LISTEN=nodes[i],
                     TOKIO_WORKER_THREADS="2"), roots[i]))
            ready(proc, nodes[i])
            return proc

        replicas = [start(i) for i in range(3)]
        s = stack.enter_context(scoped_stack())
        db = s.env[0]["DATABASE_URL"]
        sql = lambda q: sql_admin(db, q)
        payload = b"quorum fixture before acknowledgment" * 150
        request = {"batch": batch("governed", [event("managed")]),
                   "descriptor":{"subject":"retry","policy":"fixture","kind":"prompt","mode":"fastcdc"},
                   "body":base64.b64encode(payload).decode()}
        stop(s.ingests[0])
        for checkpoint, registered in [("after-object-write", "0"), ("after-catalog-commit", "1")]:
            with paused(s, Path(os.environ.get("TRAJECTORY_FAULT_BIN", BIN)), "ingest", checkpoint) as kill, ThreadPoolExecutor(1) as pool:
                reply = pool.submit(s.send, 0, request, True)
                kill()
                assert isinstance(reply.exception(timeout=10), OSError)
                assert sql("SELECT count(*) FROM wal_decision") == registered

        def takeover():
            proc = s.processes.enter_context(service("trajectory-ingest", s.env[0], s.path))
            ready(proc, s.env[0]["TRAJECTORY_INGEST_ADDR"])
            return proc

        takeover()
        receipt = s.send(0, request, True)
        assert receipt == s.send(0, request, True) and receipt["batch_seq"] == 1
        key = sql("SELECT frame_key FROM wal_decision")
        frame = (roots[0] / key).read_bytes()
        assert len(frame) % 4096 == 0 and frame[:8] == b"TRJWAL09"
        assert sql("SELECT cardinality(replicas) FROM wal_decision") == "3"
        url = f"http://{nodes[0]}/v1/frames/{key}"
        for bad in [frame, frame[:-1], bytes(len(frame))]:
            try:
                urlopen(Request(url, data=bad, method="PUT",
                        headers={"Authorization":"Bearer fixture-replica"}), timeout=5)
            except HTTPError as exc:
                assert exc.code == 409
            else:
                raise AssertionError("accepted stale or damaged frame")

        stop(replicas[0])
        (roots[1] / key).write_bytes(frame[:-1])
        next_batch=batch("on-two", [event("second")])
        second=s.send(0, next_batch)
        assert second["batch_seq"] == 2
        assert sql("SELECT cardinality(replicas) FROM wal_decision WHERE batch_seq=2") == "2"
        assert "Published" in s.project()
        assert s.sql("SELECT run_id FROM runs ORDER BY run_id") == [{"run_id":"managed"},{"run_id":"second"}]
        governed=s.api("payload",{"scope":s.scopes[0],"trace_id":"trace","source_ns":"native","run_id":"managed"})
        assert base64.b64decode(governed["body"])==payload
        stop(replicas[1])
        try:
            s.send(0, batch("on-one", [event("unacknowledged")]))
        except Rejected as exc:
            assert exc.args[0] >= 500, exc
        else:
            raise AssertionError("single replica acknowledged")
        assert sql("SELECT count(*) FROM receipt_batch") == "2"
        replicas[:2]=[start(0),start(1)]
        def archive(floor):
            subprocess.run([BIN / "trajectory-wal-archive","0",str(floor),"--collect"],env=s.env[0],check=True)
        archive(2)
        assert all(not (root / key).exists() for root in roots)
        assert sql("SELECT count(*) FROM wal_decision WHERE collected") == "1"
        archive(3)
        for proc in replicas:
            stop(proc)
        assert s.send(0,next_batch)==second
        # A fresh live reader must recover both batches from the archive.
        # Physical compaction now reads sealed Lance fragments.
        s.env[0]["TRAJECTORY_HOT_ARENA"] = "on"
        s.restart_query()
        assert s.sql("AT RELEASE 'LIVE' SELECT run_id FROM runs ORDER BY run_id") == [
            {"run_id":"managed"}, {"run_id":"second"}]
        assert "Published" in s.project(compact=True)
        return {"check":"E21","topology":"three processes on one filesystem",
                "durable_receipts":2,"quorum":[3,2],"failed_single_replica_ack":True,
                "verified_archived_frames":2,"crash_checkpoints":2}


if __name__ == "__main__":
    print(json.dumps(smoke(),sort_keys=True))
