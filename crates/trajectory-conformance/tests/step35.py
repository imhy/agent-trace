"""Exercise SIMD tape search and the independent scalar decoder on an authorized pinned release."""
import json
from scoped_stack import batch,event,rejects,scoped_stack

def smoke():
    docs={"escaped":r'{"outp\u0075t":"er\u0072or"}',"split":'{"output":["er","ror"]}',
          "long":json.dumps({"output":"X"*8192+"error"}),"missing":'{"other":"error"}',
          "plain":'{"output":"ok"}',"duplicate":r'{"output":"error","outp\u0075t":null}',
          "null":'{"output":null}',"wrong":'{"output":7}',"hidden":'{"output":"error"}'}
    with scoped_stack() as s:
        s.send(0,batch("tape",[event(k,document=v) for k,v in docs.items()]))
        s.project()
        query={"scope":s.scopes[0],"path":["output"],"literal":"error"}
        fast=s.api("search",query)
        assert [x["run_id"] for x in fast["ids"]]==["escaped","long"]
        assert fast["counters"]["byte_rejections"] and fast["counters"]["tape_rows"]
        a=s.api("search",{**query,"validity":True})
        b=s.api("search",{**query,"validity":True,"exhaustive":True})
        assert a["ids"]==b["ids"]==fast["ids"]
        assert a["counters"]["validity"]==b["counters"]["validity"]=={
            "valid":4,"absent":1,"duplicate_key_ambiguous":1,"json_null":1,"type_error":1}
        rejects(s.api,"search",{**query,"path":["private"]})
        return {"check":"E24","ids":["escaped","long"],"counters":a["counters"],"byte_rejections":fast["counters"]["byte_rejections"]}
if __name__=="__main__":
    print(json.dumps(smoke(),sort_keys=True))
