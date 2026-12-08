"""Compare executed DataFusion plans to a full sort and independent same-run witness ledger."""
import json
import os
from unittest.mock import patch
from scoped_stack import batch,event,scoped_stack

def smoke():
    with patch.dict(os.environ,TRAJECTORY_HOT_ARENA="on"),scoped_stack() as s:
        for i in [0,1]:
            s.send(i,batch("base",[event(name) for name in ["a","b","hidden"]]))
            s.project(i)
        def page(**v):
            expected=s.api("list",{**v,"physical":False})
            actual=s.api("list",{**v,"physical":True})
            assert actual["rows"]==expected["rows"]
            assert "VisibleRunScanExec" in actual["physical_plan"] and "TraceTopKExec" in actual["physical_plan"]
            return actual
        first=page(size=1,cuts={s.scopes[0]:0,s.scopes[1]:1})
        assert first["rows"][0]["run_id"]=="a" and first["next_cursor"]
        assert all(term in first["physical_plan"] for term in ("ScalarIndexQuery","fragments_scanned=","DataSourceExec","output_rows="))
        s.send(0,batch("correction",[event("c"),event("a",revision=1)]))
        s.project()
        second=page(size=1,cursor=first["next_cursor"])
        assert second["cuts"]==first["cuts"]
        for n in [63,64,65]:
            clause={"scope":"self","predicates":[{"field":"run_id","eq":"a"}]}
            q={"scope":s.scopes[0],"release":0,"entity":"run","clauses":[clause]*n}
            actual=s.api("witness",{**q,"physical":True})
            assert actual["entities"]==s.api("witness",{**q,"physical":False})["entities"]
            entity,=actual["entities"]
            assert len(entity["witnesses"])==n and all(w["run_id"]=="a" for w in entity["witnesses"])
            assert "ScopedExistsSemiJoinExec" in actual["physical_plan"] and "VisibleRunScanExec" in actual["physical_plan"]
        assert "DataSourceExec" in actual["physical_plan"] and "output_rows=" in actual["physical_plan"]
        # Distinct document fields exercise bits 63 and 64 even when identical clauses are shared.
        fields = [f"w{i}" for i in range(65)]
        s.grants[s.scopes[0]]["paths"].extend([[key] for key in fields])
        s.write_policy()
        document = json.dumps(dict.fromkeys(fields, "match"))
        s.send(0, batch("multiword", [
            event("many", trace="wide", document=document),
            event("unthreaded-root", trace="left"),
            event("left-member", trace="left", thread_id="shared", parent_run_id="unthreaded-root"),
            event("right-member", trace="right", thread_id="shared"),
        ]))
        assert s.project().strip() == "Published R3"
        distinct = [{"scope": "self", "predicates": [{"field": "document." + key, "eq": "match"}]}
                    for key in fields]
        distinct_cases = []
        def check_distinct(clauses, expected):
            query = {**q, "release": 3, "clauses": clauses}
            for physical in (False, True):
                rows = s.api("witness", {**query, "physical": physical})["entities"]
                assert [entity["id"] for entity in rows] == expected
                if rows:
                    assert rows[0]["witnesses"] == [
                        {"source_ns": "native", "trace_id": "wide", "run_id": "many"}] * len(clauses)
        for n in (63, 64, 65):
            check_distinct(distinct[:n], [["native", "wide", "many"]])
            bad = {"scope": "self", "predicates": [{"field": "document." + fields[n-1], "eq": "missing"}]}
            check_distinct([*distinct[:n-1], bad], [])
            distinct_cases.append({"clauses": n, "missing_bit": n - 1})
        # An unthreaded root can witness a clause through another member of this thread.
        mixed = {**q, "release": 3, "entity": "thread", "clauses": [
            {"scope": "root", "predicates": [{"field": "run_id", "eq": "unthreaded-root"}]},
            {"scope": "thread", "predicates": [{"field": "run_id", "eq": "right-member"}]},
        ]}
        thread_witnesses = [{"source_ns": "native", "trace_id": trace, "run_id": run} for trace, run in
                            [("left", "unthreaded-root"), ("right", "right-member")]]
        for physical in (False, True):
            assert s.api("witness", {**mixed, "physical": physical})["entities"] == [
                {"id": ["shared"], "witnesses": thread_witnesses}]
        s.grants[s.scopes[0]]["manage"] = False
        s.write_policy()
        public = s.api("witness", {**q, "physical": True})
        assert public["entities"] == actual["entities"] and public["physical_plan"] == "ScopedExistsSemiJoinExec"
        return {"check":"E26","list_plan":first["physical_plan"],"witness_plan":actual["physical_plan"],"clause_counts":[63,64,65],"distinct_clause_cases":distinct_cases,"thread_witnesses":thread_witnesses}
if __name__=="__main__":
    print(json.dumps(smoke(),sort_keys=True))
