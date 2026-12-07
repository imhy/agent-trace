"""Q10 public membership, feedback order and pinned comparison delivery."""
import json
from scoped_stack import batch, event, post, rejects, scoped_stack


def smoke():
    with scoped_stack() as s:
        scope = s.scopes[0]
        req = dict(scope=scope, dataset_id="D", experiments=["A", "B"], feedback_key="quality")
        members = [("x","A","a1",1), ("x","A","a2",2), ("z","A","az",3),
                   ("x","B","b1",2), ("y","B","b2",0)]
        s.send(0, batch("runs", [event(run, trace="T") for _, _, run, _ in members]))
        observations = [dict(kind="example", dataset_id="D", example_id=id) for id in ("x","y","z")]
        feedback = {}
        for example, experiment, run, score in members:
            subject = dict(dataset_id="D", example_id=example, experiment_id=experiment,
                           source_ns="native", trace_id="T", run_id=run)
            observations.append(dict(kind="repetition", **subject))
            feedback[run] = dict(kind="feedback", feedback_key="quality", feedback_id="judge", score=score, **subject)
            observations.append(feedback[run])
        url = s.env[0]["TRAJECTORY_INGEST_URL"] + "/v1/experiment-batches"
        admit = dict(batch_token="members", partition=0, observations=observations)
        receipt = post(url, admit)
        assert receipt == post(url, admit)
        rejects(post, url, {**admit, "observations":[observations[0]]})
        assert s.project().strip() == "Published R1"
        assert s.sql("AT RELEASE 'R1' SELECT count(*) AS n FROM raw_receipts") == [{"n":18}]
        r1 = [("x", [[("a2",2),("a1",1)], [("b1",2)]]),
              ("y",[[],[("b2",0)]]), ("z",[[("az",3)],[]])]
        r2 = [("x", [[("a1",2),("a2",2)], [("b1",2)]]), *r1[1:]]

        comparisons = []

        def verify(release, expected, path="experiment_membership"):
            results = []
            for operation in ("compare-experiments", "export-experiments"):
                response = s.api(operation, {**req, "release":release})
                exact = s.api(operation, {**req, "release":release, "exhaustive":True})
                assert response["membership"] == path and exact["membership"] == "experiment_membership_history"
                assert exact["rows"] == response["rows"] and exact.get("sha256") == response.get("sha256")
                assert response["release"] == release and response["experiments"] == ["A", "B"]
                rows = [(r["example_id"], [[(v["run_id"], v.get("score")) for v in cell] for cell in r["cells"]])
                        for r in response["rows"]]
                assert rows == expected, (release, rows, expected)
                comparisons.append({"release":release, "operation":operation, "expected":expected, "actual":rows, "membership":path})
                results.append(response)
            assert results[0]["rows"] == results[1]["rows"]
            return results[1]["sha256"]

        old_digest = verify(1, r1)
        page = s.api("compare-experiments", {**req, "size":1})
        assert [r["example_id"] for r in page["rows"]] == ["x"]
        post(url, dict(batch_token="correct", partition=1, observations=[dict(feedback["a1"], score=2, revision=1)]))
        assert s.project().strip() == "Published R2"
        new_digest = verify(2, r2)
        assert new_digest != old_digest
        assert s.project(compact=True).strip() == "Published R3"
        s.restart_query()
        assert verify(1, r1) == old_digest and verify(2, r2) == new_digest
        verify(3, r2)
        second = s.api("compare-experiments", {**req, "cursor":page["next"], "size":1})
        assert second["release"] == 1 and [r["example_id"] for r in second["rows"]] == ["y"]
        s.grants[scope]["hidden_examples"] = [["D","z"]]
        s.grants[scope]["hidden_runs"].append("az")
        s.write_policy()
        rejects(s.api, "compare-experiments", {**req, "cursor":second["next"]})
        assert verify(1, r1[:2]) != old_digest and verify(2, r2[:2]) != new_digest
        plan = s.sql("AT RELEASE 'R2' EXPLAIN ANALYZE SELECT identity_key FROM experiment_observations WHERE dataset_id='D'")
        assert "Lance" in json.dumps(plan), plan
        s.grants[scope]["hidden_examples"] = []
        s.grants[scope]["hidden_runs"] = []
        s.write_policy()
        # Remove one repetition without removing either its example or its sibling.
        member = next(row for row in observations if row["kind"] == "repetition" and row["run_id"] == "a2")
        example = next(row for row in observations if row["kind"] == "example" and row["example_id"] == "y")
        post(url,dict(batch_token="remove-member",partition=0,observations=[
            dict(member,removed=True,revision=2),dict(example,removed=True,revision=2)]))
        assert s.project().strip() == "Published R4"
        fewer = [("x", [[("a1",2)], [("b1",2)]]), r2[2]]
        changed = verify(4,fewer)
        post(url,dict(batch_token="late-member",partition=1,observations=[
            dict(member,revision=1),dict(example,revision=1)]))
        assert s.project().strip() == "Published R5"
        verify(5,fewer)
        assert verify(4,fewer) == changed and verify(1,r1) == old_digest
        plans = {}
        for field, key in [("subject_key",json.dumps(["native","T","a2"],separators=(",",":"))),
                           ("dataset_id","D"),("example_id","x"),("experiment_id","A")]:
            actual = s.sql(f"AT RELEASE 'R4' EXPLAIN ANALYZE SELECT removed FROM experiment_membership WHERE {field}='{key}'")
            assert any("ScalarIndexQuery" in r["plan"] and field+"_btree" in r["plan"] for r in actual), (field,actual)
            plans[field] = actual
        from stage_b import sql_admin
        sql_admin(s.env[0]["DATABASE_URL"],"UPDATE release SET tables=tables-'experiment_membership' WHERE id=5")
        s.restart_query()
        verify(5,fewer,path="experiment_membership_history")
        assert s.project(compact=True).strip() == "Published R6"
        verify(6,fewer)
        s.grants[scope]["hidden_runs"] = ["a1"]
        s.write_policy()
        verify(4,[("x",[[],[("b1",2)]]),r2[2]])
        return {"family":"Q10", "fixture":"query_experiments.py", "comparisons":comparisons,
                "dataset_lookup_plan":plan, "membership_plans":plans, "scope":scope, "caller":"fixture-reader", "request":req,
                "operations":["compare-experiments","export-experiments"], "releases":[1,2,3],
                "before_revocation":[r1,r2], "after_revocation":[r1[:2],r2[:2]],
                "export_digests":[old_digest,new_digest], "old_cursor_after_revocation":"denied"}


if __name__ == "__main__":
    print(json.dumps(smoke(), sort_keys=True))
