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


if __name__=="__main__":
    print(json.dumps(smoke(),sort_keys=True))
