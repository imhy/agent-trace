"""Execute the Q05–Q07 design examples through public, release-pinned requests."""
import json
import os
from unittest.mock import patch

from scoped_stack import batch, event, rejects, scoped_stack


def at(path, kind, **options):
    return {"op": "at", "path": path, "test": {"kind": kind, **options}}


def text(mode, query, **fields):
    return {"op": "text", "mode": mode, "query": query, **fields}


def smoke():
    records = {}
    with patch.dict(os.environ, TRAJECTORY_LEXICAL_SIDECAR="on",
                    TRAJECTORY_LEXICAL_MIN_FRAGMENTS="32"), scoped_stack() as s:
        scope = s.scopes[0]
        deep = ["level"] * 31
        document = "глубина"
        for part in reversed(deep):
            document = {part: document}
        metadata = ["metadata"]
        nested = metadata + ["a", "b"]
        literal = metadata + ["a.b"]
        number = ["output", "n"]
        msg = ["output", "msg"]
        grants = s.grants[scope]
        grants["paths"] = [metadata, nested, literal, number, msg, ["items", "x"],
                           ["items", "y"], ["large"], ["precise"], ["tail"], deep, ["char"], ["url"]]
        s.write_policy()

        def publish(index, token, docs, revision=0, release=1):
            def encode(value):
                return value if isinstance(value, str) else json.dumps(value, ensure_ascii=False)
            s.send(index, batch(token, [event(k, document=encode(v), revision=revision)
                                        for k, v in docs.items()]))
            assert s.project(index).strip() == f"Published R{release}"

        def check(family, predicate, expected, release=2, negate=False, project=0, explain=False, budget_fallback=False):
            request = dict(scope=s.scopes[project], release=release, predicate=predicate,
                           negate=negate, explain=explain)
            reply = s.api("filter-documents", request)
            reference = s.api("filter-documents", {**request, "exhaustive": True, "explain": False})
            assert reply["release"] == release and reply["ids"] == reference["ids"]
            actual = [x["run_id"] for x in reply["ids"]]
            assert actual == expected, (request, actual, expected)
            report = records.setdefault(family, {"family": family, "caller": "fixture-reader",
                                                 "fixture": "query_documents.py", "cases": []})
            evidence = dict(request=request, expected_ids=expected, actual_ids=actual,
                            execution=reply["execution"], exact=reference["execution"])
            if budget_fallback:
                assert reply["execution"] == "exact" and reply["index_io"]["fallback_segments"] > 0
                assert reply["index_io"]["charged_bytes"] <= 64
                evidence["budget_fallback"] = True
            elif explain and os.getenv("TRAJECTORY_REQUIRE_DOCUMENT_INDEX") == "1":
                assert reply["execution"] == "lance_index_and_residual" and reference["execution"] == "exact", reply
                assert reply["index_io"]["segments_used"] > 0 and "ScalarIndex" in reply["plan"], reply
                uncovered = reply["coverage"]["num_unindexed_fragments"]
                assert uncovered > 0 if release == 2 else uncovered == 0, reply["coverage"]
            for key in ("plan", "index_io", "coverage"):
                if key in reply:
                    evidence[key] = reply[key]
            report["cases"].append(evidence)
            return reply

        rejects(s.send, 0, batch("nesting-limit", [event("deep", document="[" * 128 + "]" * 128)]))
        # The sole phrase match arrives in its own append after the base index is built.
        publish(0, "typed-base", {
            "b": {"metadata": {"a": {"b": 1}}, "output": {"n": "10", "msg": ["quota", "exceeded"]},
                  "items": [{"x": 1}, {"y": True}], "precise": 9007199254740992},
            "c": '{"metadata":{},"output":{"n":null,"msg":[]},"large":1e9999999,"precise":null}',
            "hidden": {"metadata": {"a.b": None}, "output": {"msg": ["quota exceeded"]}},
        })
        publish(0, "typed-append", {
            "a": {**document, "metadata": {"a.b": None}, "output": {"n": 10, "msg": ["quota exceeded"]},
                  "items": [{"x": 1, "y": True}], "large": 10, "precise": 9007199254740993,
                  "tail": "word " * 2000 + "token-2001", "char": "я", "url": "https://example.test/a?q=тест"}
        }, release=2)
        witnesses = s.api("witness", {"scope": scope, "release": 2, "entity": "run", "clauses": [
            {"scope": "self", "predicates": [{"field": "run_id", "eq": "c"}]}]})
        assert [entry["id"] for entry in witnesses["entities"]] == [["native", "trace", "c"]]
        check("Q05", at(literal, "exists"), ["a"], explain=True)
        check("Q05", at(nested, "exists"), ["b"])
        check("Q05", at(nested, "exists"), ["a", "c"], negate=True)
        check("Q05", at(metadata, "exists"), ["a", "b", "c"])
        check("Q05", at(number, "is_null"), ["c"])
        prefix = check("Q05", {"op": "path_prefix", "path": metadata + ["a"]}, ["b"])
        assert prefix["ids"][0]["paths"] == [nested]
        check("Q05", at(["items", 1, "y"], "exists"), ["b"])
        check("Q06", at(number, "range", gte="10"), ["a"], explain=True)
        def check_typed(predicate, expected, release=2, posting=True):
            reply = check("Q06", predicate, expected, release=release, explain=True)
            if os.getenv("TRAJECTORY_REQUIRE_DOCUMENT_INDEX") == "1":
                assert reply["index_io"]["typed_segments"] > 0, reply
                if posting:
                    assert reply["index_io"]["scalar_postings"] > 0, reply
        check_typed(at(number, "string_equals", value="10"), ["b"])
        check_typed(at(["precise"], "number_equals", decimal="9007199254740992"), ["b"], release=1)
        check_typed(at(["precise"], "range", gt="9007199254740992", lt="9007199254740994"), ["a"], posting=False)
        check_typed(at(["items", "y"], "boolean_equals", value=True), ["a", "b"])
        check_typed(at(number, "is_null"), ["c"], posting=False)
        phrase = at(msg, "text", mode="phrase", query="quota exceeded")
        check("Q06", phrase, ["a"], explain=True)
        check("Q06", phrase, [], release=1)
        check("Q06", at(["large"], "range", gt="9"), ["b"], negate=True)
        check("Q06", at(["precise"], "number_equals", decimal="9007199254740993"), ["a"])
        check("Q06", {"op": "same_element", "path": ["items"], "all": [
            {"path": ["x"], "test": {"kind": "number_equals", "decimal": "1"}},
            {"path": ["y"], "test": {"kind": "boolean_equals", "value": True}}]}, ["a"])

        for path, mode, term in [(["tail"], "tokens", "token-2001"), (deep, "substring", "глуб"),
                                 (["char"], "substring", "я"), (["url"], "substring", "/a?q=те")]:
            check("Q07", at(path, "text", mode=mode, query=term), ["a"])
        # Use a separate project to preserve the design's literal output strings and three-run universe.
        other = s.scopes[1]
        s.grants[other]["paths"] = [["output"]]
        s.write_policy()
        publish(1, "text-base", {"b": {"output": "tool transient timeout"},
                                "c": {"output": "ok", "input": "tool timeout"},
                                "hidden": {"output": "tool timeout"}})
        publish(1, "text-append", {"a": {"output": "tool timeout"}}, release=2)
        search = text("phrase", "tool timeout", paths=[["output"]])
        check("Q07", search, ["a"], project=1, explain=True)
        check("Q07", text("tokens", "tool timeout", paths=[["output"]]), ["a", "b"], project=1)
        check("Q07", text("token_prefix", "time"), ["a", "b"], project=1)
        check("Q07", text("substring", "imeou"), ["a", "b"], project=1)
        check("Q07", text("token_prefix", "imeou"), [], project=1)
        check("Q07", text("wildcard", "*transient*", paths=[["output"]]), ["b"], project=1)
        check("Q07", search, ["b", "c"], negate=True, project=1)
        check("Q07", text("phrase", "tool timeout"), ["a"], project=1)
        rejects(s.api, "filter-documents", dict(scope=other, predicate=text("tokens", "tool", paths=[["input"]])))
        publish(0, "duplicate", {"a": '{"output":{"n":99,"n":10,"msg":["new"]}}'}, revision=1, release=3)
        check("Q06", at(number, "range", gte="10"), [], release=3)
        check("Q06", at(number, "range", gte="10"), ["b", "c"], release=3, negate=True)
        assert s.project(0, compact=True).strip() == "Published R4"
        assert s.project(1, compact=True).strip() == "Published R3"
        check_typed(at(["precise"], "number_equals", decimal="9007199254740992"), ["b"], release=4)
        check_typed(at(["precise"], "range", gt="9007199254740992"), ["a"], release=2, posting=False)
        check("Q06", phrase, [], release=4)
        check("Q06", phrase, ["a"], release=2)
        check("Q07", search, ["a"], project=1, release=3, explain=True)
        s.env[0]["TRAJECTORY_SIDECAR_GRANT"] = "64"
        s.restart_query()
        check("Q06", at(["precise"], "number_equals", decimal="9007199254740992"),
              ["b"], release=4, explain=True, budget_fallback=True)
        del s.env[0]["TRAJECTORY_SIDECAR_GRANT"]
        s.restart_query()
        s.grants[other]["hidden_runs"].append("a")
        grants["paths"].remove(number)
        s.write_policy()
        check("Q07", search, [], project=1, release=2)
        rejects(s.api, "filter-documents", dict(scope=scope, release=2, predicate=at(number, "exists")))
        rejects(s.api, "filter-documents", dict(scope=scope, release=2, predicate=at(number, "range", gt="9")))
        return records


if __name__ == "__main__":
    print(json.dumps(smoke(), sort_keys=True))
