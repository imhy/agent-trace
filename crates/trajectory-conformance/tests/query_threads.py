"""Q08 runs and message references across independently scoped traces and releases."""
import json
from scoped_stack import batch, event, rejects, scoped_stack


def smoke():
    with scoped_stack() as s:
        scope=s.scopes[0]
        def turn(run, n, thread="H", revision=0):
            t=f"2026-01-01T{8+n:02}:00:00Z"
            return [event(run,trace=f"trace-{n}",time=t,thread_id=thread,turn_id=f"T{n}",revision=revision,
                          messages=[dict(id=f"m{n}",role="assistant",content_path=["output"])],
                          document=json.dumps({"output":"reply "+str(n)})),
                    event(run,"run.finished",trace=f"trace-{n}",time=t,status="error" if n==2 else "ok")]
        s.send(0,batch("thread",[*turn("r1",1),*turn("r2",2),event("untagged"),*turn("hidden",3)]))
        s.send(2,batch("private-reuse",turn("private",2)))
        assert s.project().strip()=="Published R1"
        s.project(2)
        req=dict(scope=scope,thread_id="H",release=1)
        cases=[]
        def get(op,request):
            candidate=s.api(op,request)
            exact=s.api(op,{**request,"exhaustive":True})
            assert candidate["rows"]==exact["rows"] and exact["release"]==candidate["release"]
            cases.append(dict(operation=op,request=request,actual=candidate["rows"]))
            return candidate
        listed=get("query-threads",dict(scope=scope,release=1,min_errors=1,member_status="error",root_status="ok"))
        assert [r["thread_id"] for r in listed["rows"]]==["H"]
        header,=listed["rows"]
        assert (header["lifetime"]["turns"],header["lifetime"]["errors"])==(2,1)
        window=dict(start="2026-01-01T08:00:00Z",end="2026-01-01T09:30:00Z")
        h,=get("thread-stats",{**req,**window})["rows"]
        assert (h["window"]["turns"],h["window"]["errors"],h["lifetime"]["errors"])==(1,0,1)
        turns=get("thread-turns",req)["rows"]
        assert [(r["turn_id"],r["traces"],r["runs"][0]["run_id"]) for r in turns]==[
            ("T1",["trace-1"],"r1"),("T2",["trace-2"],"r2")]
        reverse_memberships = []
        def membership(run, trace, cut, expected_thread, expected_turn):
            row = s.api("get-run", dict(scope=scope, release=cut, run_id=run, trace_id=trace,
                                        source_ns="native"))["run"]
            actual = [row.get("thread_id"), row.get("turn_id")]
            assert actual == [expected_thread, expected_turn]
            reverse_memberships.append(dict(run=run, trace=trace, release=cut, expected=[expected_thread, expected_turn], actual=actual))
        membership("r1", "trace-1", 1, "H", "T1")
        membership("untagged", "trace", 1, None, None)
        messages=get("thread-messages",{**req,"content":True})["rows"]
        assert [(r["id"],r["content"]) for r in messages]==[("m1","reply 1"),("m2","reply 2")]
        first=get("thread-messages",{**req,"size":1})
        assert first["next_cursor"] and "content" not in first["rows"][0]
        rejects(s.api,"thread-messages",{**req,"scope":s.scopes[2]})
        s.send(0,batch("relink",[turn("r1",1,"J",revision=1)[0]]))
        assert s.project().strip()=="Published R2"
        assert s.project(compact=True).strip()=="Published R3"
        membership("r1", "trace-1", 1, "H", "T1")
        membership("r1", "trace-1", 3, "J", "T1")
        second=s.api("thread-messages",{**req,"size":1,"cursor":first["next_cursor"]})
        assert [m["id"] for m in second["rows"]]==["m2"] and second["release"]==1
        assert [r["id"] for r in get("thread-messages",{**req,"release":3})["rows"]]==["m2"]
        assert [r["id"] for r in get("thread-messages",{**req,"release":3,"thread_id":"J"})["rows"]]==["m1"]
        tie_time="2026-01-01T10:00:00Z"
        s.send(0,batch("overlap",[
            event("part",trace="another-trace",time=tie_time,thread_id="H",turn_id="T2"),
            event("part","run.finished",trace="another-trace",time="2026-01-01T10:30:00Z",status="ok"),
            event("same-time",trace="third-trace",time=tie_time,thread_id="H",turn_id="T0"),
            event("implicit",trace="one-turn",time=tie_time,thread_id="K")]))
        assert s.project().strip()=="Published R4"
        membership("implicit", "one-turn", 4, "K", "one-turn")
        assert [t["turn_id"] for t in get("thread-turns",{**req,"release":4,"thread_id":"K"})["rows"]]==["one-turn"]
        overlapping=get("thread-turns",{**req,"release":4})["rows"]
        assert [t["turn_id"] for t in overlapping]==["T0","T2"]
        assert overlapping[1]["traces"]==["another-trace","trace-2"]
        assert overlapping[1]["stats"]["p95_ns"]==30*60*1_000_000_000
        s.grants[scope]["paths"].remove(["output"])
        s.write_policy()
        assert all("content" not in m for m in get("thread-messages",{**req,"content":True})["rows"])
        rejects(s.api,"thread-messages",{**req,"cursor":first["next_cursor"]})
        s.grants[scope]["hidden_runs"].append("r2")
        s.write_policy()
        rejects(s.api, "get-run", dict(scope=scope, release=1, run_id="r2", trace_id="trace-2", source_ns="native"))
        assert not get("query-threads",dict(scope=scope,release=1,min_errors=1))["rows"]
        plans = {}
        for direction, sql, index in [
            ("thread_to_turns", "SELECT turn_id FROM run_contributions WHERE thread_id='H'", "thread_id_btree"),
            ("run_to_thread", "SELECT thread_id FROM runs WHERE trace_id='trace-1' AND source_ns='native' AND run_id='r1'", "run_id_btree"),
        ]:
            plans[direction] = s.sql(f"AT RELEASE 'R3' EXPLAIN ANALYZE {sql}")
            assert any("ScalarIndexQuery" in line["plan"] and index in line["plan"] for line in plans[direction]), plans
        return dict(family="Q08",fixture="query_threads.py",caller="fixture-reader",scope=scope,cases=cases,
                    membership_plans=plans,reverse_memberships=reverse_memberships,
                    expected=dict(threads=["H"],turns=["T1","T2"],messages=["m1","m2"],lifetime=[2,1],window=[1,0]))


if __name__=="__main__":
    print(json.dumps(smoke(),sort_keys=True))
