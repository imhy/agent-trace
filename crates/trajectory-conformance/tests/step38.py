"""Check public indexed neighbors and failure causes against a held-out failure ledger."""
import json
import os
from tempfile import TemporaryDirectory
from unittest.mock import patch
from scoped_stack import batch,event,scoped_stack

def smoke():
    with TemporaryDirectory() as index,patch.dict(os.environ,TRAJECTORY_GROUP_INDEX_DIR=index),scoped_stack() as s:
        fields=["tool_name","model_name","producer_version","instrumentation_version","run_type"]
        s.grants[s.scopes[0]]["paths"].extend([[k] for k in fields]);s.write_policy()
        rows=[]
        expected={}
        def add(name,kind,ver,status="error",tool="",model="",cause=None):
            data=dict(error="schema timeout",producer_version=ver,instrumentation_version="sdk1",run_type=kind,tool_name=tool,model_name=model)
            rows.extend([event(name,trace=name),event(name,"run.finished",trace=name,status=status,document=json.dumps(data))])
            if cause:expected[name]=cause
        for i in [1,2]:
            add("tool"+str(i),"service"+str(i),str(i),tool="billing",cause="TOOL_ENVIRONMENT_OUTAGE")
            add("model"+str(i),"generate",str(i),model="m1",cause="MODEL_PROVIDER_DEGRADATION")
        add("before","prompt","v1",status="ok")
        add("after","prompt","v2",cause="PROMPT_OR_AGENT_CODE_REGRESSION")
        add("loop","retry","v1",cause="INFINITE_RETRY_LOOP")
        for i in range(4):
            rows.append(event("loop","tool.finished",trace="loop",attempt_id="t"+str(i),
                status="error",**({"retry_of":"t"+str(i-1)} if i else {})))
            rows[-1]["event_id"]="attempt-"+str(i)
        add("hidden","generate","3",model="m1")
        s.send(0,batch("labels",rows));s.project()
        query=dict(scope=s.scopes[0],index="hnsw",audit_recall=True)
        def run():
            a=s.api("groups",query)
            actual={r["run_id"]:r["cause"] for g in a["groups"] for r in g["runs"]}
            assert actual==expected,(actual,expected)
            assert a["recall_total"]>0 and a["recall_total"]==a["recall_hits"],a
            return a
        baseline=run()
        s.grants[s.scopes[0]]["hidden_runs"].append("after");del expected["after"];s.write_policy()
        run()
        s.send(0,batch("resolved",[event("loop","run.finished",trace="loop",status="ok",revision=1)]))
        s.project();del expected["loop"]
        s.restart_query();run()
        return {"check":"E27","labels":4,"covered":baseline["indexed_rows"],"plan":baseline["index_plan"],"recall_hits":baseline["recall_hits"],"recall_total":baseline["recall_total"]}
if __name__=="__main__":
    print(json.dumps(smoke(),sort_keys=True))
