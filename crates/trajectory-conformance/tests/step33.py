"""Check public admission against an independent token ledger through races and takeover."""
from concurrent.futures import ThreadPoolExecutor
import json
import os
from unittest.mock import patch
from scoped_stack import batch,event,scoped_stack,Rejected
from stage_b import ready,service,sql_admin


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


def smoke():
    with patch.dict(os.environ, TRAJECTORY_IDENTITY="tiered", TRAJECTORY_IDENTITY_SEGMENT="4",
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
        assert s.project().strip() == "Published R1"
        second = s.send(0, req_b)
        assert second != first and s.project().strip() == "Published R2"
        check_shared_fact(s, 2, first, second)
        assert s.sql("AT RELEASE 'R2' SELECT trace_id FROM events WHERE event_id='shared/run.finished' ORDER BY trace_id") == [
            {"trace_id": "other-trace"}, {"trace_id": "shared-trace"}]
        log=(s.path/"trajectory-ingest").read_text()
        assert "negative=true" in log and "negative=false" in log and "ribbons=3" in log, log
        governed={"batch":batch("managed",[event("managed")]),"body":"cHJpdmF0ZQ==",
                  "descriptor":{"subject":"wipe","policy":"fixture","kind":"prompt","mode":"whole"}}
        s.send(0,governed,True)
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
        s.project()
        s.project(compact=True)
        check_shared_fact(s, 2, first, second)
        check_shared_fact(s, 4, first, second)
        return {"check":"E22","racing_requests":len(inputs),"identities":len(ledger),"rebuilt":True,
                "shared_revision":{"receipts":2,"winning_facts":1,"pinned_releases":[2,4]}}
if __name__=="__main__":
    print(json.dumps(smoke(),sort_keys=True))
