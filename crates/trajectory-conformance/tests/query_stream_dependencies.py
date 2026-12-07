"""I16 source and reverse repair membership for both sealed five-minute streams."""
import json
from math import ceil, log
from scoped_stack import batch, event, scoped_stack
from stage_b import service, ready


def smoke():
    with scoped_stack() as stack:
        early, late = 1767225600, 1767225900
        def time(seconds):
            return f"2026-01-01T00:{seconds//60:02d}:{seconds%60:02d}Z"
        def source(trace, end, attempt_status, rev=0):
            return [
                event("run",trace=trace,time=time(0)),
                event("run","run.finished",trace=trace,time=time(end),revision=rev,status="ok"),
                event("run","tool.finished",trace=trace,time=time(end),revision=rev,
                      event_id="attempt-end",attempt_id="attempt",status=attempt_status),
            ]
        base = source("A",30,"error") + source("B",40,"ok") + source("C",320,"timeout")
        base += [event("open",trace="A"),event("end-only","run.finished",trace="A",status="ok")]
        stack.send(0,batch("base",base))
        assert stack.project().strip()=="Published R1"
        # The same external run/attempt identity also exists in a different project.
        stack.send(1,batch("blue",source("X",50,"error")))
        assert stack.project(1).strip()=="Published R1"
        def rows(cut,columns,table,condition,index=0):
            return stack.sql(f"AT RELEASE 'R{cut}' SELECT {columns} FROM {table} WHERE {condition}",index=index)

        cases, plans = [], {}
        def verify(cut, population):
            for table,attempts in (("runs",False),("trace_edges",True)):
                for window in (early,late):
                    condition=f"stream_window_epoch_s={window}"
                    hits=rows(cut,"source_ns,trace_id,run_id",table,condition)
                    actual=sorted((r["source_ns"],r["trace_id"],r["run_id"]) for r in hits)
                    expected=sorted(("native",trace,"run") for trace,(end,_) in population.items()
                                    if (early if end<300 else late)==window)
                    assert actual==expected,(cut,table,window,expected,actual)
                    cases.append(dict(release=cut,table=table,window=window,expected=expected,actual=actual))
                    plan=stack.sql(f"AT RELEASE 'R{cut}' EXPLAIN ANALYZE SELECT run_id FROM {table} WHERE {condition}")
                    assert any("ScalarIndexQuery" in line["plan"] and "stream_window_epoch_s_btree" in line["plan"] for line in plan)
                    plans.setdefault(f"{table}/reverse",plan)
                for trace,(end,_) in population.items():
                    endpoint = " AND kind='attempt_of' AND from_id='attempt'" if attempts else ""
                    where=f"source_ns='native' AND trace_id='{trace}' AND run_id='run'{endpoint}"
                    actual=rows(cut,"stream_window_epoch_s",table,where)
                    assert actual==[{"stream_window_epoch_s":early if end<300 else late}]
                    if trace=="A":
                        plan=stack.sql(f"AT RELEASE 'R{cut}' EXPLAIN ANALYZE SELECT stream_window_epoch_s FROM {table} WHERE {where}")
                        assert any("ScalarIndexQuery" in line["plan"] for line in plan)
                        plans.setdefault(f"{table}/forward",plan)
                assert not rows(cut,"run_id",table,"stream_window_epoch_s IS NOT NULL AND trace_id='X'")
            for window in (early,late):
                members=[(n,s) for n,s in population.values() if (early if n<300 else late)==window]
                minutes = "00" if window==early else "05"
                errors=rows(cut,"error_count","tool_errors_per_5m",f"window_start=TIMESTAMP '2026-01-01 00:{minutes}:00'")
                assert errors==([{"error_count":sum(s in ("error","timeout") for _,s in members)}] if members else [])
                latency=rows(cut,"sample_count,buckets","latency_per_5m",f"window_epoch_s={window}")
                histogram={}
                for duration,_ in members:
                    bucket=str(ceil(log(duration*1_000_000_000)/log(1.01/0.99)))
                    histogram[bucket]=histogram.get(bucket,0)+1
                assert len(latency)==1 and latency[0]["sample_count"]==len(members) and json.loads(latency[0]["buckets"])==histogram
        p1={"A":(30,"error"),"B":(40,"ok"),"C":(320,"timeout")}
        verify(1,p1)
        stack.send(0,batch("move-and-correct",source("A",310,"ok",1)[1:]+source("B",50,"error",1)[1:]))
        assert stack.project().strip()=="Published R2"
        p2={**p1,"A":(310,"ok"),"B":(50,"error")}
        verify(2,p2)
        stack.send(0,batch("older",source("A",30,"error")[1:]))
        assert stack.project().strip()=="Published R3"
        verify(3,p2)
        # Remove the last error-window member. Retained latency windows keep zero samples.
        stack.send(0,batch("drain-old-window",source("B",315,"ok",2)[1:]))
        assert stack.project().strip()=="Published R4"
        p4={**p2,"B":(315,"ok")}
        verify(4,p4)
        assert stack.project(compact=True).strip()=="Published R5"
        stack.restart_query()
        verify(5,p4)
        verify(1,p1)
        with service("trajectory-query",stack.env[1],stack.resources[1][1]) as blue:
            ready(blue,stack.env[1]["TRAJECTORY_FLIGHT_ADDR"])
            assert rows(1,"trace_id","runs",f"stream_window_epoch_s={early}",index=1)==[{"trace_id":"X"}]
        with stack.restored_catalog():
            verify(2,p2)
        return dict(cases=cases,plans=plans,restored_release=2,compacted_release=5)


if __name__=="__main__":
    print(json.dumps(smoke(),sort_keys=True))
