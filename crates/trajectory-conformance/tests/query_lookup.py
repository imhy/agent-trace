"""Q01 scoped metadata, named attachment, project link and body I/O oracle."""
import base64
import hashlib
import json
from urllib.request import Request, urlopen
from unittest.mock import patch

from scoped_stack import TOKEN, batch, event, rejects, scoped_stack
from stage_e_meter import query_meter


def smoke():
    with scoped_stack() as s:
        scope = s.scopes[0]
        grant = s.grants[scope]
        grant["paths"].append(["attachments", "log"])
        s.write_policy()
        raw = b"abc"
        sha = hashlib.sha256(raw).hexdigest()
        request = {"batch":batch("attached", [event("a")]), "body":base64.b64encode(raw).decode(),
                   "descriptor":{"subject":"employee-7","policy":"local","mode":"whole","kind":"attachment","name":"log"}}
        s.send(0, request, True)
        s.send(0, batch("other",[event("b"),event("hidden")]))
        assert s.project().strip() == "Published R1"
        a = dict(run_id="a", trace_id="trace", source_ns="native")
        b = {**a, "run_id":"b"}
        hidden = {**a, "run_id":"hidden"}
        get = {"scope":scope, "release":1, **a}
        endpoint = s.env[0].get("AWS_ENDPOINT_URL","http://127.0.0.1:9000")
        with query_meter(endpoint, count_path=lambda p: "/managed/" in p) as (proxy, census), patch.dict(s.env[0], AWS_ENDPOINT_URL=proxy):
            s.restart_query()
            before = census()
            result = s.api("get-run",get)
            node = result["run"]
            assert node["run_id"] == "a" and node["scope"] == scope and result["release"] == 1
            files = node["attachments"]
            assert len(files) == 1 and (files[0]["name"],files[0]["length"],files[0]["sha256"]) == ("log",3,sha)
            link = "http://" + s.http + node["project_link"]
            def reopen():
                with urlopen(Request(link,headers={"Authorization":"Bearer "+TOKEN})) as response:
                    return json.load(response)
            assert reopen() == result
            batch_req = dict(scope=scope, release=1, keys=[b, hidden, a, b])
            listed = s.api("get-runs",batch_req)["runs"]
            assert [r["run_id"] for r in listed] == ["a","b"] and listed[1]["attachments"] == []
            metadata = census()
            assert metadata["bytes"] == before["bytes"] and metadata["gets"] == before["gets"]
            read = {**get, "name":"log", "reference":files[0]["reference"]}
            file = s.api("attachment",read)
            assert base64.b64decode(file["body"]) == raw and file["sha256"] == sha
            after = census()
            assert after["bytes"] - metadata["bytes"] == file["io"]["bytes"] > 0
            rejects(s.api, "attachment", {**read,"run_id":"b"})
            rejects(s.api, "attachment", {**read,"name":"other"})
            rejects(s.api, "payload", get)
            grant["paths"].remove(["attachments", "log"])
            s.write_policy()
            assert reopen()["run"]["attachments"] == []
            rejects(s.api, "attachment", read)
        s.restart_query()
        grant["paths"].append(["attachments", "log"])
        s.write_policy()
        s.api("payload-admin", {"scope":scope,"subject":"employee-7","policy":"local","action":"erase"})
        assert s.api("get-run",get)["run"]["attachments"] == []
        rejects(s.api, "attachment", read)
        return {"family":"Q01","fixture":"query_lookup.py","scope":scope,"caller":"fixture-reader","release":1,
                "point_request":get,"batch_request":batch_req,"expected_ids":["a","b"],
                "actual_ids":[r["run_id"] for r in listed],"attachment_sha256":sha,
                "metadata_body_gets":metadata["gets"]-before["gets"],"metadata_body_bytes":metadata["bytes"]-before["bytes"],
                "fetch_body_bytes":after["bytes"]-metadata["bytes"],"revoked_attachment":"denied","erased_attachment":"denied"}


if __name__ == "__main__":
    print(json.dumps(smoke(),sort_keys=True))
