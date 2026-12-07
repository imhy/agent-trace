"""Q02 replay order, trace membership, root scope and continuation across physical rewrites."""
import json
import subprocess
import os
from unittest.mock import patch
from scoped_stack import OPERATOR, batch, event, scoped_stack
from stage_b import BIN, sql_admin


def smoke():
    with patch.dict(os.environ, TRAJECTORY_HOT_ARENA="on"), scoped_stack() as s:
        scope = s.scopes[0]
        # The child sorts before its parent by both ID and time.
        s.send(0, batch("tree", [event("c", trace="T",parent_run_id="p",time="2026-01-01T09:00:00Z"),
            event("p",trace="T",time="2026-01-01T10:00:00Z"),event("z",trace="U"),
            event("a",trace="cycle",parent_run_id="b"), event("b",trace="cycle",parent_run_id="a"),
            event("d",trace="cycle",parent_run_id="a"),event("orphan",trace="incomplete",parent_run_id="unknown")]))
        assert s.project().strip() == "Published R1"
        req = dict(scope=scope, source_ns="native", trace_id="T",release=1)
        members = s.api("trace-members",req)["rows"]
        assert [r["run_id"] for r in members] == ["c","p"] and members[0]["parent_run_id"]=="p"
        roots = s.api("trace-roots",req)["rows"]
        assert [r["run_id"] for r in roots] == ["p"]
        def trace(key, *args):
            return json.loads(subprocess.check_output([BIN/"trajectory","trace",key,*args],
                        env={**s.env[0],"TRAJECTORY_API_TOKEN":OPERATOR},text=True))
        live = trace("T","--release","LIVE", "--page-size","1")
        assert [r["id"] for r in live["nodes"]] == ["p"]
        first = trace("T","--release","R1","--page-size","1")
        assert [n["id"] for n in first["nodes"]] == ["p"] and first["next_cursor"]
        cycle = trace("cycle")["nodes"]
        assert [(r["id"],r.get("replay_issue")) for r in cycle] == [("a","cycle"),("b","cycle"),("d",None)]
        orphan = trace("incomplete")["nodes"][0]
        assert orphan["replay_issue"] == "unresolved_endpoint" and orphan["parent_id"] == "unknown"
        s.send(0, batch("new", [event("a",trace="T",parent_run_id="c")]))
        assert s.project().strip() == "Published R2"
        assert s.project(compact=True).strip() == "Published R3"
        s.restart_query()
        second = trace("T","--cursor",first["next_cursor"],"--page-size","1")
        assert second["release"] == "R1" and not second["next_cursor"]
        assert [(n["id"],n["parent_id"]) for n in second["nodes"]] == [("c","p")]
        assert [n["id"] for n in trace("T","--release","R3")["nodes"]] == ["p","c","a"]
        assert [n["id"] for n in trace("T","--cursor",live["next_cursor"])["nodes"]] == ["c"]
        # Simulate the six-table predecessor in this disposable schema. A same-cut
        # compaction must be able to reconstruct ranks from its existing Lance data.
        sql_admin(s.env[0]["DATABASE_URL"], "UPDATE release SET tables=tables-'trace_replay' WHERE id=3")
        assert s.project(compact=True).strip() == "Published R4"
        assert [n["id"] for n in trace("T","--release","R4")["nodes"]] == ["p","c","a"]
        return {"family":"Q02","fixture":"query_tree.py","scope":scope,"caller":"fixture-reader and fixture-sql-operator",
                "request":req,"root_ids":[r["run_id"] for r in roots],"member_ids":[r["run_id"] for r in members],
                "expected_pinned_pages":[["p"],["c"]],"actual_pinned_pages":[[n["id"] for n in p["nodes"]] for p in [first,second]],
                "after_compaction":3,"old_release":1}


if __name__ == "__main__":
    print(json.dumps(smoke(),sort_keys=True))
