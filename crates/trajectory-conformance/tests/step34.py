"""Check live cost corrections, Flight reads and retained snapshots through restart and seal."""
import json
import os
import subprocess
from unittest.mock import patch
from scoped_stack import OPERATOR,batch,event,scoped_stack,rejects
from stage_b import BIN, ROOT, sql_admin


def smoke():
    ownership = "gateway::arena::tests::published_views_keep_original_arrow_arrays_during_update_and_eviction"
    output = subprocess.check_output(
        ["cargo", "test", "--locked", "-p", "trajectory-query", "--lib", ownership,
         "--", "--exact", "--format", "pretty"], cwd=ROOT, text=True)
    assert f"test {ownership} ... ok" in output
    with patch.dict(os.environ,TRAJECTORY_HOT_ARENA="on",TRAJECTORY_ARENA_TRACE="1",TRAJECTORY_ARENA_TRACES="1"), scoped_stack() as s:
        def submit(token,cost,revision):
            s.send(0,batch(token,[event("active",revision=revision,cost_units=cost,
                    cost_currency="USD",cost_scale=0)]))
        def cli(*args):
            return json.loads(subprocess.check_output([BIN/"trajectory",*args],
                env=dict(s.env[0],TRAJECTORY_API_TOKEN=OPERATOR),text=True))
        args={"scope":s.scopes[0],"source_ns":"native","trace_id":"trace","run_id":"active"}
        submit("initial",10,0)
        first=s.api("cost",{**args,"release":0})
        assert first["cost"]["cost_units"]==10
        pinned="L"+str(-first["release"])
        run=cli("run","trace","active","--release",pinned)
        assert run["node"]["id"]=="active" and isinstance(run["node"]["revision"],int)
        assert cli("trace","trace","--release","LIVE")["nodes"][0]["id"]=="active"
        submit("corrected",6,1)
        for label,expected in [(pinned,10),("LIVE",6)]:
            assert s.sql(f"AT RELEASE '{label}' SELECT cost_units FROM runs")==[{"cost_units":expected}]
        assert "arrow_arena" in (s.path/"trajectory-query").read_text()
        assert s.project().strip() == "Published R1"
        generation = "SELECT generation FROM release_head"
        first_generation = int(sql_admin(s.env[0]["DATABASE_URL"], generation))
        s.send(0,batch("evict",[event("background",trace="other")]))
        assert len(s.sql("AT RELEASE 'LIVE' SELECT run_id FROM runs"))==2
        tenant, project = s.scopes[0].split("/")
        assert s.sql("AT RELEASE 'LIVE' SELECT DISTINCT tenant_id,project_id FROM runs") == [
            {"tenant_id":tenant, "project_id":project}]
        assert cli("run","trace","active","--release",pinned)["node"]["revision"]==run["node"]["revision"]
        assert s.project().strip() == "Published R2"
        next_generation = int(sql_admin(s.env[0]["DATABASE_URL"], generation))
        assert next_generation > first_generation
        assert s.sql("AT RELEASE 'R2' SELECT cost_units FROM runs WHERE run_id='active'") == [{"cost_units":6}]
        assert s.api("cost", {**args, "release": first["release"]})["cost"]["cost_units"] == 10
        s.restart_query()
        assert cli("run","trace","active","--release",pinned)["node"]["revision"]==run["node"]["revision"]
        assert s.sql("AT RELEASE 'R1' SELECT cost_units FROM runs")==[{"cost_units":6}]
        assert s.api("cost",{**args,"release":0})["cost"]["cost_units"]==6
        s.grants[s.scopes[0]]["hidden_runs"].append("active")
        s.write_policy()
        rejects(s.api,"cost",{**args,"release":first["release"]})
        return {"check":"E23","held_pin_cost":10,"corrected_cost":6,"recovered_after_seal":True,
                "held_arrow_view_test":ownership,"writer_generations":[first_generation,next_generation]}

if __name__=="__main__":
    print(json.dumps(smoke(),sort_keys=True))
