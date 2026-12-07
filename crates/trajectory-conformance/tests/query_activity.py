"""Q12 pins page membership and aggregates only authorized completed roots."""
import json
from scoped_stack import batch,event,rejects,scoped_stack


def smoke():
    with scoped_stack() as s:
        scope=s.scopes[0]
        def completed(run,user,hour,tokens,cost,**attrs):
            time=f"2026-01-01T{hour:02}:00:00Z"
            return [event(run,time=time,user_id=user,**attrs),
                    event(run,"run.finished",time=time,status="ok",total_tokens=tokens,cost_currency="USD",cost_scale=0,cost_units=cost)]
        s.send(0,batch("base",[*completed("a","A",9,4,1),*completed("b","B",10,6,2),
             *completed("child","A",11,100,100,parent_run_id="a"),*completed("hidden","A",11,90,10),
             *completed("outside","B",12,20,3),event("open",user_id="B")]))
        assert s.project().strip()=="Published R1"
        selection=dict(scope=scope,start="2026-01-01T09:00:00Z",end="2026-01-01T12:00:00Z")
        pages=[]
        def check(release,expected,**opts):
            request={**selection,"release":release,**opts}
            result=s.api("user-activity",request)
            def summarize(reply):
                return [(r["user_id"],r["stats"]["count"],int(r["stats"]["total_tokens"]),r["stats"]["cost"]["USD"]) for r in reply["rows"]]
            actual=summarize(result)
            assert actual==expected,(actual,expected)
            if "cursor" not in opts:
                assert summarize(s.api("user-activity",{**request,"exhaustive":True}))==expected
            pages.append(dict(release=release,expected=expected,actual=actual))
            return result
        a=("A",1,4,"1"); b=("B",1,6,"2")
        first=check(1,[b],size=1)
        s.send(0,batch("new",[ *completed("a2","A",11,3,1)]))
        assert s.project().strip()=="Published R2"
        assert s.project(compact=True).strip()=="Published R3"
        s.restart_query()
        second=check(1,[a],size=1,cursor=first["next_cursor"])
        assert not second["next_cursor"]
        check(2,[("A",2,7,"2"),b])
        again=check(3,[("A",2,7,"2")],size=1)
        s.grants[scope]["hidden_users"]=["A"]
        s.write_policy()
        rejects(s.api,"user-activity",{**selection,"cursor":again["next_cursor"]})
        check(2,[b])
        check(1,[],user_id="A")
        return dict(family="Q12",scope=scope,caller="fixture-reader",fixture="query_activity.py",selection=selection,
                    pages=pages,suppressed_user="A")


def bucket_trial():
    from stage_b import sql_admin
    with scoped_stack() as s:
        scope=s.scopes[0]
        s.grants[scope]["hidden_runs"]=[]
        s.write_policy()
        def root(run,trace,user,minute,ms,status,charge=None,tokens=None,rev=0):
            start=f"2026-01-01T09:{minute:02d}:00.000Z"
            finish=f"2026-01-01T09:{minute:02d}:00.{ms:03d}Z"
            cost={} if charge is None else dict(cost_currency=charge[0],cost_units=charge[1],cost_scale=charge[2])
            return [event(run,trace=trace,time=start,user_id=user,revision=rev),
                    event(run,"run.finished",trace=trace,time=finish,status=status,revision=rev,total_tokens=tokens,**cost)]
        s.send(0,batch("buckets",[*root("a","T","U",0,1,"ok",("USD",125,2),4),
            *root("b","T","U",1,80,"error",("USD",-2,1),7),
            *root("c","Z","U",6,3,"ok",("EUR",3,0)), *root("d","Z","V",4,5,"ok")]))
        assert s.project().strip()=="Published R1"
        selection=dict(scope=scope,start="2026-01-01T09:00:00Z",end="2026-01-01T09:10:00Z",user_id="U")
        cases=[]
        def check(cut, path, expected, **options):
            req={**selection,"release":cut,**options}
            result=s.api("user-activity",req)
            exact=s.api("user-activity",{**req,"exhaustive":True})
            assert result["rows"]==exact["rows"] and result["population"]["input"]==path,(req,result,exact)
            assert exact["population"]["input"]=="runs"
            assert result["population"]["policy"]==exact["population"]["policy"]
            actual=[(r["user_id"],r["stats"]["count"],r["stats"]["errors"],r["stats"]["cost"],r["stats"]["total_tokens"],
                      r["stats"]["p50_ns"],r["stats"]["p95_ns"]) for r in result["rows"]]
            assert actual==expected,(req,actual,expected)
            cases.append(dict(request=req,expected=expected,actual=actual,population=result["population"]))
        materialized="completed_root_usage_5m"
        original=[("U",3,1,{"USD":"1.05","EUR":"3"},"11",3_000_000,80_000_000)]
        changed=[("U",2,0,{"USD":"1.25","EUR":"3"},"4",1_000_000,3_000_000)]
        check(1,materialized,original)
        check(1,"run_contributions",[("U",2,1,{"USD":"-0.2","EUR":"3"},"7",3_000_000,80_000_000)],
              start="2026-01-01T09:00:30Z")
        s.send(0,batch("relink-user",root("b","T","V",9,90,"timeout",("GBP",12,1),9,rev=1)))
        assert s.project().strip()=="Published R2"
        assert s.project(compact=True).strip()=="Published R3"
        s.restart_query()
        check(1,materialized,original)
        check(3,materialized,changed)
        check(3,materialized,[("V",2,1,{"GBP":"1.2"},"9",5_000_000,90_000_000)],user_id="V")
        plans={}
        for field,predicate in [("user_id","user_id='U'"),("window_epoch_s","window_epoch_s=1767258000")]:
            plan=s.sql(f"AT RELEASE 'R3' EXPLAIN ANALYZE SELECT trace_id FROM completed_root_usage_5m WHERE {predicate}")
            assert any(field+"_btree" in line["plan"] and "ScalarIndexQuery" in line["plan"] for line in plan),plan
            plans[field]=plan
        sql_admin(s.env[0]["DATABASE_URL"],"UPDATE release SET tables=tables-'completed_root_usage_5m' WHERE id=3")
        s.restart_query()
        check(3,"run_contributions",changed)
        assert s.project(compact=True).strip()=="Published R4"
        check(4,materialized,changed)
        s.grants[scope]["hidden_runs"]=["a"]
        s.write_policy()
        check(1,"run_contributions",[("U",2,1,{"USD":"-0.2","EUR":"3"},"7",3_000_000,80_000_000)])
        s.grants[scope]["hidden_runs"]=[]
        s.grants[scope]["hidden_users"]=["U"]
        s.write_policy()
        check(1,materialized,[])
        return dict(index="I14",cases=cases,plans=plans)

if __name__=="__main__":
    result=smoke()
    result["bucket_trial"]=bucket_trial()
    print(json.dumps(result,sort_keys=True))
