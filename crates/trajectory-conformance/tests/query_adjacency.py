"""I04 typed one-hop navigation against an independently authored edge ledger."""
import json
from scoped_stack import batch, event, rejects, scoped_stack


def smoke():
    with scoped_stack() as s:
        scope = s.scopes[0]
        def member(run, parent=None, **kw):
            return event(run, trace="T", **({"parent_run_id": parent} if parent else {}), **kw)
        def tool(run, attempt, prior=None):
            return {**event(run, "tool.started", trace="T", attempt_id=attempt),
                    "event_id": run + "-" + attempt, **({"retry_of": prior} if prior else {})}
        a = member("a", "p")
        s.send(0, batch("edges", [a, member("b", "p"), member("p"), member("hidden", "p"),
                                  member("c", "hidden"), member("orphan", "unknown"),
                                  tool("a","one"), tool("a","two","one"), tool("b","two"),
                                  event("other",trace="other",parent_run_id="p")]))
        assert s.project().strip() == "Published R1"
        cases = []
        def trace(cut, run, kind, direction, expected, attempt=None, **opts):
            request = dict(scope=scope, source_ns="native", trace_id="T", release=cut, run_id=run,
                           kind=kind, direction=direction, **opts)
            if attempt is not None:
                request["attempt_id"] = attempt
            result = s.api("trace-neighbors", {**request,"explain":True})
            actual = [(r["run_id"],r["from_id"],r["to_id"]) for r in result["rows"]]
            assert actual == expected, (request,actual,expected)
            index = "from_id_btree" if direction == "outgoing" else "to_id_btree"
            assert index in result["plan"] and "ScalarIndexQuery" in result["plan"], result["plan"]
            cases.append(dict(request=request,actual=actual,expected=expected,plan=result["plan"]))
            return result
        pa=("a","a","p"); pb=("b","b","p")
        trace(1,"a","parent","outgoing",[pa])
        trace(1,"p","parent","incoming",[pa,pb])
        trace(1,"c","parent","outgoing",[])
        trace(1,"hidden","parent","incoming",[])
        trace(1,"orphan","parent","outgoing",[("orphan","orphan","unknown")])
        trace(1,"a","attempt_of","incoming",[("a","one","a"),("a","two","a")])
        trace(1,"b","attempt_of","outgoing",[("b","two","b")],"two")
        trace(1,"a","retry_of","outgoing",[("a","two","one")],"two")
        trace(1,"a","retry_of","incoming",[("a","two","one")],"one")
        trace(1,"b","retry_of","outgoing",[],"two")
        old=trace(1,"p","parent","incoming",[pa],size=1)
        assert old["next_cursor"]
        s.send(0,batch("relink",[{**a,"parent_run_id":"b","revision":1}]))
        assert s.project().strip()=="Published R2"
        assert s.project(compact=True).strip()=="Published R3"
        s.restart_query()
        trace(1,"p","parent","incoming",[pb],size=1,cursor=old["next_cursor"])
        trace(3,"p","parent","incoming",[pb])
        trace(3,"a","parent","outgoing",[("a","a","b")])
        s.grants[scope]["hidden_runs"].append("p")
        s.write_policy()
        trace(1,"a","parent","outgoing",[])
        request=dict(scope=scope,source_ns="native",trace_id="T",run_id="p",kind="parent",direction="incoming")
        rejects(s.api,"trace-neighbors",{**request,"cursor":old["next_cursor"]})
        rejects(s.api,"trace-neighbors",{**request,"attempt_id":"one"})
        return dict(family="Q02", index="I04", fixture="query_adjacency.py", cases=cases)


if __name__=="__main__":
    print(json.dumps(smoke(),sort_keys=True))
