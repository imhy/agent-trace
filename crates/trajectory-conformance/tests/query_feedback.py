"""I13 public same-instance predicates, typed values and ordered revision arbitration."""
import json

from scoped_stack import batch, event, post, rejects, scoped_stack
from stage_b import sql_admin


def smoke():
    with scoped_stack() as s:
        scope = s.scopes[0]
        base = dict(scope=scope, dataset_id="D")
        subject = dict(source_ns="native", trace_id="T", run_id="a")
        url = s.env[0]["TRAJECTORY_INGEST_URL"] + "/v1/experiment-batches"
        def change(kind, **fields):
            return dict(dataset_id="D", example_id="E", kind=kind, **fields)
        def assessment(id, key, score, value, **updates):
            return change("feedback", experiment_id="F", feedback_id=id, feedback_key=key,
                          score=score, value=value, **{**subject, **updates})
        def ingest(token, partition, observations):
            return post(url, dict(batch_token=token, partition=partition, observations=observations))
        s.send(0, batch("runs", [event("a", trace="T"), event("b", trace="T"), event("hidden", trace="T")]))
        admitted = [change("example")]
        admitted += [change("repetition", experiment_id="F", **{**subject, "run_id": r})
                     for r in ("a", "b", "hidden")]
        a = assessment("first", "quality", 1, "10")
        b = assessment("other", "quality", 8, 10, run_id="b")
        admitted += [a, assessment("second", "risk", 9, True), b,
                     assessment("masked", "quality", 1, "10", run_id="hidden")]
        ingest("base", 1, admitted)
        assert s.project().strip() == "Published R1"

        cases = []
        def check(cut, selection, expected, *, physical=None):
            request = {**base, "release": cut, **selection}
            fast = s.api("query-feedback", {**request, "explain": True})
            exact = s.api("query-feedback", {**request, "exhaustive": True})
            assert fast["rows"] == exact["rows"]
            actual = [(r["run_id"], r["feedback_id"], r.get("score"), r.get("value"), r["revision"])
                      for r in fast["rows"]]
            assert actual == expected, (request, actual, expected)
            if physical:
                assert physical + "_btree" in fast["plan"] and "ScalarIndexQuery" in fast["plan"], fast["plan"]
            cases.append(dict(request=request, actual=actual, expected=expected, execution=fast["execution"],
                              physical_index=physical + "_btree" if physical else None,
                              physical_plan=fast["plan"] if physical else None))
            return fast
        first = ("a", "first", 1, "10", 0)
        other = ("b", "other", 8, 10, 0)
        second = ("a", "second", 9, True, 0)
        check(1, {"subject": subject, "feedback_key": "quality", "score_gte": 8}, [])
        check(1, {"subject": subject}, [first, second], physical="subject_key")
        check(1, {"value": "10"}, [first], physical="value_text")
        check(1, {"value": 10}, [other], physical="value_number")
        check(1, {"value": True}, [second], physical="value_bool")
        check(1, {"feedback_id": "other"}, [other], physical="feedback_id")
        check(1, {"feedback_key": "risk"}, [second], physical="feedback_key")
        check(1, {"score_lte": 2}, [first], physical="score")
        check(1, {"revision": 0}, [first, second, other], physical="revision")
        page = s.api("query-feedback", {**base, "release": 1, "size": 1})
        assert page["next"] and page["rows"][0]["feedback_id"] == "first"

        ingest("correction", 1, [{**a, "score": 5, "value": False, "revision": 2},
                                 {**b, "removed": True, "revision": 3}])
        assert s.project().strip() == "Published R2"
        winner = ("a", "first", 5, False, 2)
        check(2, {"feedback_key": "quality"}, [winner])
        check(2, {"value": "10"}, [])
        check(1, {"value": "10"}, [first])
        # An earlier partition wins an equal revision. Lower late revisions cannot
        # revive a removed feedback instance or replace a winning score.
        ingest("late", 0, [{**a, "score": 4, "revision": 1}, {**b, "revision": 2},
                           {**a, "value": "chosen", "score": 6, "revision": 2}])
        assert s.project().strip() == "Published R3"
        chosen = ("a", "first", 6, "chosen", 2)
        check(3, {"feedback_key": "quality"}, [chosen])
        assert s.project(compact=True).strip() == "Published R4"
        s.restart_query()
        check(4, {"revision": 2}, [chosen], physical="revision")
        next_page = s.api("query-feedback", {**base, "size": 1, "cursor": page["next"]})
        assert next_page["release"] == 1 and next_page["rows"][0]["feedback_id"] == "second"
        # Simulate a retained release from before the winning projection and bootstrap
        # the next cut from its raw observation history. Both retain the old answer.
        sql_admin(s.env[0]["DATABASE_URL"], "UPDATE release SET tables=tables-'feedback_current' WHERE id=4")
        s.restart_query()
        assert check(4, {"value": "chosen"}, [chosen])["execution"] == "feedback_history_winners"
        assert s.project(compact=True).strip() == "Published R5"
        check(5, {"value": "chosen"}, [chosen], physical="value_text")
        s.grants[scope]["hidden_examples"] = [["D", "E"]]
        s.write_policy()
        check(1, {"score_lte": 10}, [])
        check(5, {}, [])
        rejects(s.api, "query-feedback", {**base, "cursor": page["next"]})
        rejects(s.api, "query-feedback", {**base, "value": {"untyped": True}})
        rejects(s.api, "query-feedback", {**base, "score_gte": 3, "score_lte": 2})
        return dict(family="Q10", index="I13", fixture="query_feedback.py", cases=cases)


if __name__ == "__main__":
    print(json.dumps(smoke(), sort_keys=True))
