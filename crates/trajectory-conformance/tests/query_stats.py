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


def trace_trial():
    from stage_b import sql_admin
    with scoped_stack() as stack:
        scope = stack.scopes[0]
        stack.grants[scope]["hidden_runs"] = []
        stack.write_policy()
        def open_run(run, trace, ms, user, thread):
            return event(run, trace=trace, time=f"2026-01-01T09:00:00.{ms:03d}Z",
                         user_id=user, thread_id=thread)
        def close_run(run, trace, ms, status, currency, units, scale, tokens, revision=0):
            return event(run, "run.finished", trace=trace, time=f"2026-01-01T09:00:00.{ms:03d}Z",
                         status=status, cost_currency=currency, cost_units=units, cost_scale=scale,
                         total_tokens=tokens, revision=revision)
        stack.send(0, batch("trace-population", [
            open_run("one","A",0,"u","H"), close_run("one","A",10,"error","USD",115,2,4),
            open_run("two","A",5,"v","J"), close_run("two","A",35,"ok","USD",-1,1,2),
            open_run("one","B",2,"u","H"), close_run("one","B",4,"timeout","EUR",7,0,3),
            open_run("one","C",90,"u","H"), open_run("two","C",80,"u","H"),
            close_run("two","C",99,"ok","USD",0,0,0),
        ]))
        assert stack.project().strip() == "Published R1"
        request = dict(scope=scope, grain="trace", start=START, end=END, bucket_seconds=600)
        cases = []
        def check(cut, source, expected, **options):
            req = {**request, "release":cut, **options}
            candidate = stack.api("group-stats",req)
            exact = stack.api("group-stats",{**req,"exhaustive":True})
            assert candidate.pop("input") == source and exact.pop("input") == "runs"
            assert candidate == exact and candidate["policy"] and candidate["grain"] == "trace", (candidate,exact)
            actual = [(b["group"], b["stats"]["count"], b["stats"]["errors"], b["stats"]["p95_ns"],
                       b["stats"]["cost"], b["stats"]["total_tokens"]) for b in candidate["buckets"]]
            assert actual == expected, (req,actual,expected)
            cases.append(dict(request=req,input=source,actual=actual,expected=expected))
        path = "trace_summaries"
        original = [(None,3,2,35_000_000,{"USD":"1.05","EUR":"7"},"9")]
        corrected = [(None,3,1,40_000_000,{"USD":"1.9","EUR":"7"},"11")]
        check(1,path,original)
        check(1,path,[("timeout",1,1,2_000_000,{"EUR":"7"},"3")],dimension="status",filter={"status":"timeout"})
        check(1,path,[(None,1,1,35_000_000,{"USD":"1.05"},"6"),
                      ("u",2,1,2_000_000,{"EUR":"7","USD":"0"},"3")],dimension="user_id")
        check(1,"run_contributions",[(None,3,2,10_000_000,{"USD":"1.15","EUR":"7"},"7")],thread_id="H")
        stack.send(0,batch("trace-repair",[close_run("one","A",40,"ok","USD",2,0,6,revision=1)]))
        assert stack.project().strip() == "Published R2"
        assert stack.project(compact=True).strip() == "Published R3"
        stack.restart_query()
        check(1,path,original)
        check(3,path,corrected)
        plans = stack.sql("AT RELEASE 'R3' EXPLAIN ANALYZE SELECT trace_id FROM trace_summaries WHERE status='timeout'")
        assert any("status_btree" in row["plan"] and "ScalarIndexQuery" in row["plan"] for row in plans), plans
        sql_admin(stack.env[0]["DATABASE_URL"], "UPDATE release SET tables=tables-'trace_summaries' WHERE id=3")
        stack.restart_query()
        check(3,"run_contributions",corrected)
        assert stack.project(compact=True).strip() == "Published R4"
        check(4,path,corrected)
        stack.grants[scope]["hidden_users"] = ["u"]
        stack.write_policy()
        check(1,path,original,dimension="user_id")
        stack.grants[scope]["hidden_runs"] = ["one"]
        stack.write_policy()
        check(1,"run_contributions",[(None,2,0,30_000_000,{"USD":"-0.1"},"2")])
        return dict(index="I14", grain="trace", cases=cases, plan=plans)


if __name__=="__main__":
    result = smoke()
    result["trace_trial"] = trace_trial()
    print(json.dumps(result,sort_keys=True))
