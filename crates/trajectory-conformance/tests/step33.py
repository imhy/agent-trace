"""Check public admission against an independent token ledger through races and takeover."""
from concurrent.futures import ThreadPoolExecutor
import json
import os
from unittest.mock import patch
from scoped_stack import batch,event,scoped_stack,Rejected
from stage_b import ready,service,sql_admin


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
        assert sql_admin(db,"SELECT count(*) FROM receipt_batch")==str(len(ledger)+1)
        return {"check":"E22","racing_requests":len(inputs),"identities":len(ledger),"rebuilt":True}
if __name__=="__main__":
    print(json.dumps(smoke(),sort_keys=True))
