"""I04 causal links use the full identity of both endpoints and the reader's project cuts."""
import json
from urllib.request import Request, urlopen

from scoped_stack import TOKEN, batch, event, rejects, scoped_stack


def smoke():
    with scoped_stack() as s:
        red, blue, private = s.scopes
        def endpoint(scope, trace, run, attempt=None, ns="native"):
            value = dict(scope=scope, source_ns=ns, trace_id=trace, run_id=run)
            if attempt is not None:
                value["attempt_id"] = attempt
            return value

        src = endpoint(red, "T", "origin")
        red_peer = endpoint(red, "Z", "peer")
        blue_peer = endpoint(blue, "Z", "peer")
        dangling = endpoint(red, "missing", "peer")
        secret = endpoint(private, "X", "secret")
        hidden = endpoint(red, "Z", "hidden")
        tool = endpoint(red, "T", "origin", "first")
        attempt = endpoint(blue, "Z", "peer", "first")
        source = event("origin", trace="T", links=[dict(kind="spawn", **target) for target in
                       (blue_peer, red_peer, dangling, hidden, secret, red_peer)])
        first = event("origin", "tool.started", trace="T", attempt_id="first",
                      links=[dict(kind="send_receive", **attempt)])
        s.send(0, batch("origin-links", [source, first, event("peer", trace="Z"), event("hidden", trace="Z")]))
        s.send(1, batch("remote-links", [event("peer", trace="Z", links=[
                    dict(kind="join", **src), dict(kind="corrects", **tool)]), event("origin", trace="T",
                    links=[dict(kind="spawn", **red_peer)]),
                    event("peer","tool.started",trace="Z",attempt_id="first")]))
        s.send(2, batch("denied", [event("secret", trace="X", links=[dict(kind="spawn", **red_peer)])]))
        for i in range(3):
            assert s.project(i).strip() == "Published R1"
        cases = []
        def check(node, kind, direction, expected, *, token=TOKEN, **options):
            req = {**node, "kind":kind, "direction":direction, **options}
            answer = s.api("trace-neighbors", {**req, "explain":True}, token)
            actual = [(r["from"],r["to"],r["target_state"]) for r in answer["rows"]]
            assert actual == expected, (req, actual, expected)
            for row in answer["rows"]:
                assert row["kind"] == kind
                assert row["event_id"] and row["incarnation"] and row["batch_seq"] >= 1 and row["ordinal"] >= 0
            idx = "from_key_btree" if direction == "outgoing" else "to_key_btree"
            if expected:
                assert idx in answer["plan"] and "ScalarIndexQuery" in answer["plan"], answer["plan"]
            cases.append(dict(request=req, expected=expected, actual=actual, cuts=answer["cuts"],
                              plan=answer["plan"], principal=token))
            return answer

        old = {red:1, blue:1}
        blue_src = endpoint(blue, "T", "origin")
        check(src,"spawn","outgoing", [(src,blue_peer,"resolved"),(src,red_peer,"resolved"),
                                      (src,dangling,"unresolved")], cuts=old)
        page = check(src,"spawn","outgoing",[(src,blue_peer,"resolved")],size=1,cuts=old)
        check(red_peer,"spawn","incoming",[(blue_src,red_peer,"resolved"),(src,red_peer,"resolved")])
        check(blue_peer,"spawn","incoming",[(src,blue_peer,"resolved")])
        check(dangling,"spawn","incoming",[(src,dangling,"unresolved")])
        check(tool,"send_receive","outgoing",[(tool,attempt,"resolved")])
        check(attempt,"send_receive","incoming",[(tool,attempt,"resolved")])
        check(blue_peer,"send_receive","incoming",[])
        check(blue_peer,"join","outgoing",[(blue_peer,src,"resolved")])
        check(src,"join","incoming",[(blue_peer,src,"resolved")])
        check(blue_peer,"corrects","outgoing",[(blue_peer,tool,"resolved")])
        check(tool,"corrects","incoming",[(blue_peer,tool,"resolved")])
        check(src,"spawn","outgoing",[(src,red_peer,"resolved"),(src,dangling,"unresolved")],token="red-only")
        check(src,"spawn","incoming",[])
        rejects(s.api,"trace-neighbors",{**src,"kind":"spawn","direction":"outgoing","cuts":{**old, private:1}})
        # Replacing one winning event retracts only its links. The target of
        # an earlier dangling edge now exists, and an older delivery is ignored.
        s.send(0,batch("change-links",[{**source,"revision":1,"links":[dict(kind="continuation",**red_peer),
               dict(kind="spawn",**dangling)]}, event("peer",trace="missing")]))
        assert s.project().strip()=="Published R2"
        s.send(0,batch("stale-links",[source]))
        assert s.project().strip()=="Published R3"
        assert s.project(compact=True).strip()=="Published R4"
        s.restart_query()
        second=check(src,"spawn","outgoing",[(src,red_peer,"resolved")],size=1,cursor=page["next_cursor"])
        assert second["cuts"]==old and second["next_cursor"]
        last=check(src,"spawn","outgoing",[(src,dangling,"unresolved")],size=1,cursor=second["next_cursor"])
        assert last["next_cursor"] is None
        check(src,"spawn","outgoing",[(src,dangling,"resolved")],release=4)
        check(src,"continuation","outgoing",[(src,red_peer,"resolved")],release=4)
        check(red_peer,"spawn","incoming",[(blue_src,red_peer,"resolved")],release=4)
        rejects(s.api,"trace-neighbors",{**src,"kind":"join","direction":"outgoing","cursor":page["next_cursor"]})
        rejects(s.api,"trace-neighbors",{**src,"kind":"spawn","direction":"outgoing","cursor":page["next_cursor"],"cuts":{red:4,blue:1}})

        # A link in an actual OTLP/HTTP export inherits the authenticated
        # project and OTLP namespace. An absent linked span stays addressable.
        otlp_src=endpoint(red,"01"*16,"02"*8,ns="otlp")
        otlp_to=endpoint(red,"03"*16,"04"*8,ns="otlp")
        span=dict(traceId=otlp_src["trace_id"],spanId=otlp_src["run_id"],name="caller",
                  startTimeUnixNano="1795168800000000000",endTimeUnixNano="1795168800001000000",
                  links=[dict(traceId=otlp_to["trace_id"],spanId=otlp_to["run_id"])])
        wire=json.dumps({"resourceSpans":[{"scopeSpans":[{"spans":[span]}]}]}).encode()
        req=Request(s.env[0]["TRAJECTORY_INGEST_URL"]+"/v1/traces",data=wire,
                    headers={"Authorization":"Bearer "+TOKEN,"Content-Type":"application/json"})
        with urlopen(req,timeout=30) as response:
            assert response.status==200
        assert s.project().strip()=="Published R5"
        check(otlp_src,"link","outgoing",[(otlp_src,otlp_to,"unresolved")])
        check(otlp_to,"link","incoming",[(otlp_src,otlp_to,"unresolved")])
        s.grants[blue]["hidden_runs"].append("peer")
        s.write_policy()
        check(src,"spawn","outgoing",[(src,red_peer,"resolved"),(src,dangling,"unresolved")],cuts=old)
        check(blue_peer,"spawn","incoming",[],cuts=old)
        rejects(s.api,"trace-neighbors",{**src,"kind":"spawn","direction":"outgoing","cursor":page["next_cursor"]})
        return dict(family="Q02",index="I04",fixture="query_links.py",cases=cases)


if __name__ == "__main__":
    print(json.dumps(smoke(), sort_keys=True))
