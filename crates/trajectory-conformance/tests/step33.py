"""Check public admission against an independent token ledger through races and takeover."""
from concurrent.futures import ThreadPoolExecutor
import json
import os
import re
import subprocess
from unittest.mock import patch
from scoped_stack import batch,event,scoped_stack,Rejected
from stage_b import BIN, ready,service,sql_admin
from blueprint_bench import local_replicas


def check_shared_fact(stack, release, first, second):
    rows = stack.sql(f"""AT RELEASE 'R{release}' SELECT partition,batch_seq,event_id
        FROM raw_receipts WHERE trace_id='shared-trace' AND event_id='shared/run.finished' ORDER BY partition,batch_seq""")
    assert rows == [{"partition": receipt["partition"], "batch_seq": receipt["batch_seq"],
                     "event_id": "shared/run.finished"} for receipt in (first, second)]
    key = "".join(s.encode().hex() + "!" for s in ("acme", "red", "native", "shared-trace", "shared/run.finished"))
    plan = stack.sql(f"AT RELEASE 'R{release}' EXPLAIN ANALYZE SELECT event_id FROM events WHERE identity_key='{key}'")
    assert any("identity_key_btree" in row["plan"] and "ScalarIndexQuery" in row["plan"] for row in plan), plan
    facts = stack.sql(f"""AT RELEASE 'R{release}' SELECT partition,batch_seq,source_ns,trace_id,event_id
        FROM events WHERE identity_key='{key}'""")
    assert facts == [{"partition": first["partition"], "batch_seq": first["batch_seq"],
                      "source_ns": "native", "trace_id": "shared-trace", "event_id": "shared/run.finished"}], facts


def published(stack, release, algorithm, compact=False):
    result = subprocess.run([BIN / "trajectory-writer", "--compact" if compact else "--once"],
                            env=stack.env[0], capture_output=True, text=True, check=True)
    assert result.stdout.strip() == f"Published R{release}"
    reports = [json.loads(line.removeprefix("fact_index ")) for line in result.stderr.splitlines()
               if line.startswith("fact_index ")]
    assert reports and all(segment == algorithm for segment in reports[-1]["segments"]), result.stderr
    assert reports[-1]["unindexed_fragments"] == 0
    return reports[-1]


def negative_probe(stack, release):
    # Keep the missing key inside the bounds of the populated leaf so the
    # plan has to consult the filter to bypass the cold exact page.
    for i in range(8):
        parts = ("acme", "red", "native", "trace", f"r03/absent-{i}")
        key = "".join(s.encode().hex() + "!" for s in parts)
        sql = f"SELECT event_id FROM events WHERE identity_key='{key}'"
        assert stack.sql(f"AT RELEASE 'R{release}' {sql}") == []
        rows = stack.sql(f"AT RELEASE 'R{release}' EXPLAIN ANALYZE {sql}")
        for row in rows:
            plan = row["plan"]
            if "identity_key_btree" in plan and re.search(r"membership_pages_skipped=[1-9]", plan):
                return plan
    raise AssertionError("no verified membership negative observed")


def smoke():
    with local_replicas() as (wal, _, _), patch.dict(os.environ, **wal, TRAJECTORY_IDENTITY="tiered",
                    TRAJECTORY_IDENTITY_TRACE="1"), scoped_stack() as s:
        db=s.env[0]["DATABASE_URL"]
        requests=[batch(str(i),[event("r"+str(i))]) for i in range(19)]
        for i,req in enumerate(requests):
            req["partition"]=i%2
        ledger={}
        with ThreadPoolExecutor(8) as pool:
            inputs=[req for req in requests for _ in range(4)]
            for req,reply in zip(inputs,pool.map(lambda r:s.send(0,r),inputs)):
                assert ledger.setdefault(req["batch_token"],reply)==reply
        try:
            s.send(0,batch("3",[event("different")]))
        except Rejected as exc:
            assert exc.args[0]==409,exc
        else:
            raise AssertionError("conflicting retry accepted")
        shared = [event("shared", "run.finished", trace="shared-trace", status="error", revision=3)]
        req_a = batch("shared-a", shared)
        sibling = {**shared[0], "trace_id": "other-trace"}
        req_b = {**batch("shared-b", [*shared, sibling]), "partition": 1}
        first = s.send(0, req_a)
        active = published(s, 1, "cuckoo")
        active_plan = negative_probe(s, 1)
        second = s.send(0, req_b)
        assert second != first
        published(s, 2, "cuckoo")
        check_shared_fact(s, 2, first, second)
        assert s.sql("AT RELEASE 'R2' SELECT trace_id FROM events WHERE event_id='shared/run.finished' ORDER BY trace_id") == [
            {"trace_id": "other-trace"}, {"trace_id": "shared-trace"}]
        log=(s.path/"trajectory-ingest").read_text()
        assert "receipt_exact hit=true" in log and "receipt_exact hit=false" in log, log
        governed={"batch":batch("managed",[event("managed")]),"body":"cHJpdmF0ZQ==",
                  "descriptor":{"subject":"wipe","policy":"fixture","kind":"prompt","mode":"whole"}}
        s.send(0,governed,True)
        published(s, 3, "cuckoo")
        s.api("payload-admin",{"scope":s.scopes[0],"subject":"wipe","policy":"fixture","action":"erase"})
        assert sql_admin(db,"SELECT value FROM identity_epoch")=="1"
        assert s.send(0,requests[0])==ledger["0"]
        s.ingests[0].terminate()
        s.ingests[0].wait(timeout=10)
        proc=s.processes.enter_context(service("trajectory-ingest",s.env[0],s.path))
        ready(proc,s.env[0]["TRAJECTORY_INGEST_ADDR"])
        for req in requests:
            assert s.send(0,req)==ledger[req["batch_token"]]
        assert s.send(0, req_a) == first and s.send(0, req_b) == second
        assert sql_admin(db,"SELECT count(*) FROM receipt_batch")==str(len(ledger)+3)
        # No new receipt follows erasure. The worker still replaces the filters
        # over retained metadata and fences the new index at the same cut.
        sealed = published(s, 4, "ribbon")
        assert sql_admin(db, "SELECT count(DISTINCT input_cut),max(event_identity_epoch) FROM release WHERE id IN (3,4)") == "1|1"
        assert s.project(compact=True).strip() == "Published R5"
        s.restart_query()
        sealed_plan = negative_probe(s, 5)
        negative_probe(s, 1)
        check_shared_fact(s, 2, first, second)
        check_shared_fact(s, 4, first, second)
        return {"check":"E22","racing_requests":len(inputs),"identities":len(ledger),"rebuilt":True,
                "journal":"nvme","active":active,"sealed":sealed,"active_plan":active_plan,"sealed_plan":sealed_plan,
                "shared_revision":{"receipts":2,"winning_facts":1,"pinned_releases":[2,4]}}
if __name__=="__main__":
    print(json.dumps(smoke(),sort_keys=True))
