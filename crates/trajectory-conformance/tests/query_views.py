"""Q13 saved filter revisions, authorized distinct facets, suggestions and drill links."""
import json
from concurrent.futures import ThreadPoolExecutor
from urllib.request import Request,urlopen
from scoped_stack import TOKEN,batch,event,rejects,scoped_stack


def smoke():
    with scoped_stack() as s:
        scope=s.scopes[0]
        def finish(name,status,tags,rev=0):
            return event(name,"run.finished",status=status,document=json.dumps({"tags":tags,"private":"secret"}),revision=rev)
        s.send(0,batch("base",[finish("a","error",["net","net"]),finish("b","error",["io"]),
                               finish("c","ok",["net"]),finish("hidden","error",["secret"])]))
        assert s.project().strip()=="Published R1"
        grants=s.grants[scope]
        grants["paths"].append(["tags"])
        s.write_policy()
        spec={"filter":{"run":{"status":"error"}},"facet_path":["tags"]}
        validate=s.api("validate-filter",{"scope":scope,"spec":spec})
        assert validate["valid"]
        rejects(s.api,"validate-filter",dict(scope=scope,spec={**spec,"facet_path":["private"]}))
        discovery=s.api("discover-fields",{"scope":scope})
        assert ["tags"] in discovery["document_paths"] and ["private"] not in discovery["document_paths"]
        view=dict(scope=scope,name="failures",version=1)
        save={**view,"spec":spec,"release":1}
        with ThreadPoolExecutor(2) as pool:
            a,b=pool.map(lambda _:s.api("save-view",save),range(2))
        assert a==b
        rejects(s.api,"save-view",{**save,"spec":{"filter":{},"facet_path":["tags"]}})
        rejects(s.api,"save-view",{**save,"version":3})
        cases=[]
        def check(op,query,expected,kind):
            actual=s.api(op,query)
            assert s.api(op,{**query,"exhaustive":True})==actual
            values=([(v["value"],v["count"]) for v in actual["values"]] if kind=="values" else
                    [v["run_id"] for v in actual["rows"]])
            assert values==expected
            cases.append(dict(operation=op,query=query,expected=expected,actual=values))
            return actual
        check("open-view",view,["a","b"],"rows")
        check("facet-counts",view,[("io",1),("net",1)],"values")
        check("facet-suggestions",{**view,"prefix":"n"},[("net",1)],"values")
        result=check("facet-drilldown",{**view,"value":"net"},["a"],"rows")
        link="http://"+s.http+result["rows"][0]["project_link"]
        def reopen():
            with urlopen(Request(link,headers={"Authorization":"Bearer "+TOKEN})) as resp:
                return json.load(resp)
        assert reopen()["run"]["run_id"]=="a" and reopen()["release"]==1
        s.send(0,batch("correction",[finish("a","ok",["db"],1)]))
        assert s.project().strip()=="Published R2"
        doc={"op":"at","path":["tags"],"test":{"kind":"string_equals","value":"io"}}
        v2={**view,"version":2}
        s.api("save-view",{**v2,"spec":{"filter":{"document":doc},"facet_path":["tags"]},"release":2})
        s.project(compact=True)
        s.restart_query()
        check("open-view",v2,["b"],"rows")
        check("open-view",view,["a","b"],"rows")
        rejects(s.api,"open-view",{**view,"release":2})
        grants["hidden_runs"].append("a")
        s.write_policy()
        check("facet-counts",view,[("io",1)],"values")
        grants["paths"].remove(["tags"])
        s.write_policy()
        rejects(s.api,"facet-counts",view)
        rejects(s.api,"open-view",v2)
        return dict(family="Q13",scope=scope,caller="fixture-reader",fixture="query_views.py",cases=cases,
                    versions=[1,2],saved_release=[1,2])


if __name__=="__main__":
    print(json.dumps(smoke(),sort_keys=True))
