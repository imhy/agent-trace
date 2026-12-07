"""Run the pinned-page browser ledger separately on both instanced backends."""
import json
import os
from unittest.mock import patch
from stage_l import hardware_renderer, trial
from scoped_stack import scoped_stack,batch,event,TOKEN
from urllib.request import Request,urlopen

def smoke():
    backends={}
    for mode in ["webgl2","webgpu"]:
        with patch.dict(os.environ,TRAJECTORY_TEST_RENDERER=mode),scoped_stack() as s:
            result=trial(s)
            s.send(0,batch("compression",[event("repeated-prefix-"+str(i),trace="compress") for i in range(128)]))
            s.project()
            def wire(codec):
                body={"scope":s.scopes[0],"trace_id":"compress","page_size":256}
                if codec: body["compression"]=codec
                req=Request("http://"+s.http+"/v1/trace/arrow",data=json.dumps(body).encode(),headers={"Content-Type":"application/json","Authorization":"Bearer "+TOKEN})
                with urlopen(req,timeout=20) as res:
                    return len(res.read()),int(res.headers["x-ipc-raw-bytes"])
            raw,_=wire(None);compressed,original=wire("lz4")
            assert compressed<original==raw,(compressed,original,raw)
            hardware=hardware_renderer(mode,result["renderer"])
            if os.environ.get("TRAJECTORY_BROWSER_GPU")=="hardware":
                assert hardware,(mode,result["renderer"],result["browser"])
            backends[mode]={"hardware":hardware,"host":result["browser"],"renderer":result["renderer"],"nodes":result["nodes"],"browser":result["browser"]["chrome"],"lz4_page_bytes":compressed,"uncompressed_page_bytes":raw,"revoked":result["revoked_page_denied"]}
    return {"check":"E29","backends":backends}
if __name__=="__main__":
    print(json.dumps(smoke(),sort_keys=True))
