"""Compare the native JSON leaf index with decoded public search at pinned releases."""
import json
import os
from unittest.mock import patch

from scoped_stack import batch, event, scoped_stack


def smoke():
    with (patch.dict(os.environ, TRAJECTORY_LEXICAL_SIDECAR="on", TRAJECTORY_LEXICAL_MIN_FRAGMENTS="32"),
          scoped_stack() as s):
        request = {"scope": s.scopes[0], "path": ["output"], "literal": "needle", "explain": True}
        docs = {"a": r'{"outp\u0075t":"n\u0065edle"}', "b": '{"output":["need","edle"]}',
                "hidden": '{"output":"needle tailword"}', "overflow": json.dumps({"output":"x"*8400+"needle"})}
        s.send(0, batch("base", [event(k, document=v) for k,v in docs.items()]))
        assert s.project().strip() == "Published R1"

        def verify(expected, **opts):
            query = {**request, **opts}
            ans = s.api("search", query)
            exact = s.api("search", {**query, "exhaustive": True})
            assert ans["ids"] == exact["ids"] and [v["run_id"] for v in exact["ids"]] == expected, (ans, exact)
            return ans

        initial = verify(["a","overflow"], release=1)
        assert initial["sidecar_used"] and initial["sidecar_io"]["gets"] >= 3, initial
        assert "document_trigram_json" in initial["index_plan"] and "metrics=" in initial["index_plan"]
        assert initial["index_coverage"]["num_unindexed_fragments"] == 0
        limited = verify(["a","overflow"], release=1, byte_grant=50)
        assert not limited["sidecar_used"] and limited["sidecar_io"]["charged_bytes"] <= 50
        assert limited["sidecar_io"]["fallback_segments"] > 0
        s.send(0, batch("rev", [event("a", document='{"output":"clear"}', revision=1),
                                 event("tail", document='{"output":"tailword"}')]))
        assert s.project().strip() == "Published R2"
        tail = verify(["tail"], release=2, literal="tailword")
        assert tail["sidecar_used"] and tail["index_coverage"]["num_unindexed_fragments"] > 0, tail
        assert s.project(compact=True).strip() == "Published R3"
        s.restart_query()
        compact = verify(["tail"], release=3, literal="tailword")
        assert compact["sidecar_used"] and compact["index_coverage"]["num_unindexed_fragments"] == 0
        assert verify(["overflow"], release=3)["sidecar_used"]
        assert verify(["a","overflow"], release=1)["sidecar_used"]
        s.grants[s.scopes[0]]["hidden_runs"].extend(["overflow","tail"])
        s.write_policy()
        assert verify(["a"], release=1)["sidecar_used"]
        verify([], release=2, literal="tailword")
        verify([], release=3, literal="tailword")
        return {"check":"E25", "releases":[1,2,3], "io":initial["sidecar_io"], "grant_fallback":True,
                "uncovered_fragments":tail["index_coverage"]["num_unindexed_fragments"],
                "plans":{name:ans["index_plan"] for name,ans in (("sealed",initial),("partial",tail),("compacted",compact))}}


if __name__ == "__main__":
    print(json.dumps(smoke(), sort_keys=True))
