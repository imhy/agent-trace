"""Q09 independently fixes the population, exact costs, quantiles and drilldown."""
import json
from scoped_stack import batch, event, post, rejects, scoped_stack

START = "2026-01-01T09:00:00Z"
END = "2026-01-01T09:10:00Z"


def smoke():
    with scoped_stack() as s:
        scope = s.scopes[0]
        def start(name):
            return event(name, time=START, thread_id="H", turn_id="T", user_id="u", parent_run_id="a" if name=="b" else None)
        def finish(name, ms, status, units, scale, **extra):
            return event(name, "run.finished", time=f"2026-01-01T09:00:00.{ms:03}Z",
                         status=status, cost_currency="USD", cost_units=units, cost_scale=scale, **extra)
        s.send(0, batch("base", [start("a"), finish("a",10,"error",200,2,total_tokens=4),
                                 start("b"), finish("b",30,"ok",3,0,total_tokens=7),
                                 start("hidden"), finish("hidden",99,"error",888,0)]))
        rep = dict(dataset_id="D",example_id="X",experiment_id="E",source_ns="native",trace_id="trace",run_id="a")
        observations = [dict(kind="example",dataset_id="D",example_id="X"),
                        dict(kind="repetition",**rep), dict(kind="feedback",**rep,feedback_id="F",feedback_key="quality",score=1.0)]
        post(s.env[0]["TRAJECTORY_INGEST_URL"]+"/v1/experiment-batches",
             dict(batch_token="scores",partition=0,observations=observations))
        assert s.project().strip()=="Published R1"
        req = dict(scope=scope,start=START,end=END,bucket_seconds=300,feedback_key="quality")
        cases = []
        def paired(release, op="group-stats", **opts):
            request = {**req, "release":release, **opts}
            candidate = s.api(op,request)
            exact = s.api(op,{**request,"exhaustive":True})
            assert candidate.pop("input")=="run_contributions" and exact.pop("input")=="runs"
            assert candidate==exact and candidate["release"]==release
            cases.append({"operation":op,"request":request,"actual":candidate})
            return candidate
        def verify(release, cost):
            buckets = paired(release)["buckets"]
            assert len(buckets)==2 and buckets[0]["bucket_start"]==START
            stats=buckets[0]["stats"]
            assert (stats["count"],stats["errors"],stats["error_rate"],stats["cost"],stats["p95_ns"])==(
                2,1,{"numerator":1,"denominator":2},{"USD":cost},30_000_000)
            assert stats["cost_samples"]==2 and stats["total_tokens"]=="11" and stats["mean_feedback"]==1.0
            empty=buckets[1]["stats"]
            assert empty["latency_samples"]==empty["count"]==0 and empty["p95_ns"] is None
            ids=paired(release,"stats-drilldown", drill=dict(bucket_start=START,metric="errors"))["ids"]
            assert [i["id"] for i in ids]==[["native","trace","a"]]
        verify(1,"5")
        for grain,key in [("trace",["native","trace"]),("turn",["H","native","T"])]:
            grouped=paired(1,grain=grain)["buckets"][0]["stats"]
            assert (grouped["count"],grouped["errors"],grouped["p95_ns"],grouped["cost"])==(1,1,30_000_000,{"USD":"5"})
            ids=paired(1,"stats-drilldown",grain=grain, drill=dict(bucket_start=START,metric="count"))["ids"]
            assert [i["id"] for i in ids]==[key] and [x["run_id"] for x in ids[0]["runs"]]==["a","b"]
        grouped=paired(1,dimension="status",filter=dict(status="error"))["buckets"]
        assert [(r["group"],r["stats"]["count"]) for r in grouped]==[("error",1)]
        s.send(0,batch("charge-correction",[finish("a",10,"error",1,0,revision=1,total_tokens=4)]))
        assert s.project().strip()=="Published R2"
        verify(2,"4")
        assert s.project(compact=True).strip()=="Published R3"
        s.restart_query()
        verify(1,"5")
        verify(3,"4")
        s.grants[scope]["hidden_examples"]=[["D","X"]]
        s.write_policy()
        assert paired(1)["buckets"][0]["stats"]["feedback_samples"]==0
        s.grants[scope]["hidden_runs"].append("a")
        s.write_policy()
        restricted=paired(1)["buckets"][0]["stats"]
        assert restricted["count"]==1 and restricted["errors"]==0 and restricted["cost"]=={"USD":"3"}
        rejects(s.api,"group-stats",{**req,"end":START})
        return dict(family="Q09",fixture="query_stats.py",caller="fixture-reader",scope=scope,cases=cases,
                    expected={"R1":{"n":2,"errors":1,"cost_usd":"5","p95_ns":30_000_000,"error_ids":["a"]},
                              "R2":{"n":2,"errors":1,"cost_usd":"4","p95_ns":30_000_000,"error_ids":["a"]}})


if __name__=="__main__":
    print(json.dumps(smoke(),sort_keys=True))
