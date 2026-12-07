"""Query an immutable lexical sidecar before and after revision, compaction and revocation."""
import json
import os
from unittest.mock import patch
from scoped_stack import batch,event,scoped_stack

def smoke():
    with patch.dict(os.environ,TRAJECTORY_LEXICAL_SIDECAR="on"),scoped_stack() as s:
        request={"scope":s.scopes[0],"path":["output"],"literal":"needle"}
        docs={"a":r'{"outp\u0075t":"n\u0065edle"}',"b":'{"output":["need","edle"]}',
              "hidden":'{"output":"needle"}',"overflow":json.dumps({"output":"x"*8400+"needle"})}
        s.send(0,batch("base",[event(k,document=v) for k,v in docs.items()]))
        s.project()
        def verify(expected,**opts):
            q={**request,**opts}
            result=s.api("search",q)
            exact=s.api("search",{**q,"exhaustive":True})
            assert result["ids"]==exact["ids"] and [v["run_id"] for v in exact["ids"]]==expected
            return result
        initial=verify(["a","overflow"])
        assert initial["sidecar_used"] and initial["sidecar_io"]["gets"]>=3
        assert not verify(["a","overflow"],byte_grant=50)["sidecar_used"]
        s.send(0,batch("rev",[event("a",document='{"output":"clear"}',revision=1)]))
        s.project()
        s.project(compact=True)
        assert verify(["overflow"])["sidecar_used"]
        assert verify(["a","overflow"],release=1)["sidecar_used"]
        s.grants[s.scopes[0]]["hidden_runs"].append("overflow")
        s.write_policy()
        assert verify(["a"],release=1)["sidecar_used"]
        return {"check":"E25","pinned_release":1,"io":initial["sidecar_io"],"grant_fallback":True}
if __name__=="__main__":
    print(json.dumps(smoke(),sort_keys=True))
