"""I15 checks indexed payload locators against current grants and key custody at each pin."""
import base64
import json
import os
from unittest.mock import patch

from scoped_stack import batch, event, rejects, scoped_stack
from stage_b import sql_admin
from stage_e_meter import query_meter
from stage_g import require, s3


def smoke():
    with scoped_stack() as s:
        scope = s.scopes[0]
        s.grants[scope]["paths"].append(["attachments", "log"])
        s.write_policy()
        def send(token, run, subject, data, revision=0):
            s.send(0, {"batch":batch(token, [event(run, trace="T", revision=revision)]),
                       "descriptor":dict(subject=subject,policy="local",mode="fastcdc",kind="attachment",name="log"),
                       "body":base64.b64encode(data).decode()}, True)
        common = b"repeated training document with identical bytes" * 1024
        send("a", "a", "erase", common)
        send("b", "b", "hold", common)
        send("c", "c", "erase", common)
        send("h", "hidden", "erase", common)
        assert s.project().strip()=="Published R1"
        admin = dict(scope=scope, policy="local")
        def action(subject, kind, **opts):
            return s.api("payload-admin",{**admin,"subject":subject,"action":kind,**opts})
        def run(cut, name):
            return dict(scope=scope, source_ns="native", trace_id="T", run_id=name, release=cut)
        def files(cut, name):
            return s.api("get-run",run(cut,name))["run"]["attachments"]
        cases = []
        def deps(cut, subject, expected, **opts):
            result = action(subject,"dependencies",release=cut,**opts)
            actual = [(row["run_id"],row["revision"]) for row in result["rows"]]
            assert actual==expected, (cut,subject,actual,expected)
            cases.append(dict(release=cut,subject=subject,expected=expected,actual=actual))
            return result
        erase = files(1,"a")[0]["reference"]
        held = files(1,"b")[0]["reference"]
        assert erase != held
        plans = []
        point=s.sql("AT RELEASE 'R1' SELECT run_key,domain_id FROM payload_bindings WHERE run_id='a'")[0]
        for field,value in [("run_key",point["run_key"]),("domain_id",point["domain_id"]),("payload_ref",erase)]:
            plan=s.sql(f"AT RELEASE 'R1' EXPLAIN ANALYZE SELECT event_id FROM payload_bindings WHERE {field}='{value}'")
            assert any(field+"_btree" in row["plan"] and "ScalarIndexQuery" in row["plan"] for row in plan),plan
            plans.append(dict(field=field,plan=plan))
        deps(1,"erase",[("a",0),("c",0)])
        first=deps(1,"erase",[("a",0)],size=1)
        assert first["next_cursor"]
        action("hold","hold")
        send("move","a","hold",b"corrected",1)
        assert s.project().strip()=="Published R2"
        assert s.project(compact=True).strip()=="Published R3"
        s.restart_query()
        deps(1,"erase",[("c",0)],size=1,cursor=first["next_cursor"])
        deps(3,"erase",[("c",0)])
        deps(3,"hold",[("a",1),("b",0)])
        assert files(3,"a")[0]["reference"] not in [erase, held]
        # Restore a predecessor manifest without the derived table. Exercise
        # historical lookup followed by bootstrap from pinned winning events.
        sql_admin(s.env[0]["DATABASE_URL"],"UPDATE release SET tables=tables-'payload_bindings' WHERE id=3")
        s.restart_query()
        deps(3,"hold",[("a",1),("b",0)])
        assert files(3,"b")[0]["reference"]==held
        assert s.project(compact=True).strip()=="Published R4"
        deps(4,"erase",[("c",0)])
        expected = s.sql("AT RELEASE 'R2' SELECT domain_id,run_key,identity_key,payload_ref,revision FROM payload_bindings ORDER BY identity_key")
        rebuilt = s.sql("AT RELEASE 'R4' SELECT domain_id,run_key,identity_key,payload_ref,revision FROM payload_bindings ORDER BY identity_key")
        assert expected==rebuilt and len(rebuilt)==4
        endpoint=s.env[0]["AWS_ENDPOINT_URL"]
        bucket=os.environ.get("TRAJECTORY_BUCKET","trajectory")
        backup={key:require(s3("GET",f"{endpoint}/{bucket}/{key}"),200).body for key in action("erase","inventory")["packs"]}
        assert backup
        action("erase","erase")
        for key,body in backup.items():
            require(s3("PUT",f"{endpoint}/{bucket}/{key}",body),200)
        with query_meter(endpoint,count_path=lambda p:"/managed/" in p) as (proxy,census), patch.dict(s.env[0],AWS_ENDPOINT_URL=proxy):
            s.restart_query()
            before=census()
            for cut in (1,3,4):
                deps(cut,"erase",[])
                assert files(cut,"c")==[]
                rejects(s.api,"attachment",{**run(cut,"c"),"name":"log","reference":erase})
            assert files(1,"a")==[]
            deps(1,"erase",[],size=1,cursor=first["next_cursor"])
            after=census()
            assert after["gets"]==before["gets"] and after["bytes"]==before["bytes"]
            for cut in (1,3,4):
                data=s.api("attachment",{**run(cut,"b"),"name":"log","reference":held})
                assert base64.b64decode(data["body"])==common
            assert census()["bytes"]>after["bytes"]
        # The service reads its storage endpoint at startup. Reconnect to the
        # direct store before the remaining pinned reads outlive the meter.
        s.restart_query()
        rejects(s.api,"payload-admin",{**admin,"action":"erase","subject":"hold"})
        bookmark=deps(4,"hold",[("a",1)],size=1)["next_cursor"]
        s.grants[scope]["hidden_runs"].append("a")
        s.write_policy()
        rejects(s.api,"payload-admin",{**admin,"action":"dependencies","subject":"hold","cursor":bookmark})
        deps(4,"hold",[("b",0)])
        return dict(index="I15",family="Q01",cases=cases,plans=plans,rebuilt_bindings=len(rebuilt),
                    restored_ciphertext_packs=len(backup), denied_body_bytes=after["bytes"]-before["bytes"],
                    retained_body_bytes=len(common))


if __name__=="__main__":
    print(json.dumps(smoke(),sort_keys=True))
