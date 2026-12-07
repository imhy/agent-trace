"""Check release-scoped Lance neighbors and failure causes through the public API."""
import json
import os
import shutil
import time
from pathlib import Path
from tempfile import TemporaryDirectory
from unittest.mock import patch

from scoped_stack import batch, event, scoped_stack


def smoke():
    with (TemporaryDirectory() as root,
          patch.dict(os.environ, TRAJECTORY_GROUP_INDEX_DIR=root), scoped_stack() as s):
        scope = s.scopes[0]
        fields = ("tool_name", "model_name", "producer_version", "instrumentation_version", "run_type")
        s.grants[scope]["paths"].extend([[k] for k in fields])
        s.write_policy()
        rows = []
        expected = {}

        def add(name, kind, ver, *, status="error", tool="", model="", cause=None,
                error="schema timeout"):
            doc = dict(error=error, producer_version=ver, instrumentation_version="sdk1",
                       run_type=kind, tool_name=tool, model_name=model)
            rows.extend([event(name, trace=name),
                         event(name, "run.finished", trace=name, status=status, document=json.dumps(doc))])
            if cause:
                expected[name] = cause

        # Tool and model outages use identical text. Only authorized structural
        # and version evidence separates their causes.
        for i in (1, 2):
            add(f"tool{i}", f"service{i}", str(i), tool="billing", cause="TOOL_ENVIRONMENT_OUTAGE")
            add(f"model{i}", "generate", str(i), model="m1", cause="MODEL_PROVIDER_DEGRADATION")
        add("before", "prompt", "v1", status="ok")
        add("after", "prompt", "v2", cause="PROMPT_OR_AGENT_CODE_REGRESSION")
        add("loop", "retry", "v1", cause="INFINITE_RETRY_LOOP")
        for i in range(4):
            attempt = event("loop", "tool.finished", trace="loop", attempt_id=f"t{i}", status="error",
                            **({"retry_of": f"t{i-1}"} if i else {}))
            rows.append({**attempt, "event_id": f"attempt-{i}"})
        add("hidden", "generate", "3", model="m1")
        for i in range(19):
            add(f"sample{i}", "worker", "v1", error=f"fault{i} witness{i}", cause="UNDETERMINED")
        s.send(0, batch("labels", rows))
        assert s.project().strip() == "Published R1"

        def run(release, labels):
            req = dict(scope=scope, release=release)
            exact = s.api("groups", {**req, "index": "exact"})
            ans = s.api("groups", {**req, "index": "hnsw", "audit_recall": True})
            actual = {r["run_id"]: r["cause"] for group in ans["groups"] for r in group["runs"]}
            assert actual == labels, (actual, labels)
            assert ans["groups"] == exact["groups"] and ans["release"] == release
            assert ans["indexed_rows"] == 16 and ans["unindexed_rows"] > 0, ans
            assert "ANNSubIndex" in ans["index_plan"] and "metrics=" in ans["index_plan"]
            assert ans["recall_total"] > 0 and ans["recall_hits"] == ans["recall_total"], ans
            return ans

        started = time.perf_counter()
        baseline = run(1, expected)
        verified_diagnosis_ms = (time.perf_counter() - started) * 1000
        # K=1 ensures that a returned unique uncovered neighbor actually wins
        # against the covered graph, even when the requested set is very small.
        nearest = s.api("groups", dict(scope=scope, release=1, index="hnsw", neighbors=1,
                                       audit_recall=True, method="embedding"))
        assert nearest["unindexed_rows"] and nearest["tail_self_hits"] == nearest["unindexed_rows"]
        assert nearest["recall_hits"] == nearest["recall_total"]

        s.grants[scope]["hidden_runs"].append("after")
        s.write_policy()
        del expected["after"]
        revoked = run(1, expected)
        assert revoked["index_generation"] != baseline["index_generation"]
        s.send(0, batch("resolved", [event("loop", "run.finished", trace="loop", status="ok", revision=1)]))
        assert s.project().strip() == "Published R2"
        corrected = {key: value for key, value in expected.items() if key != "loop"}
        new = run(2, corrected)
        assert new["index_generation"] != revoked["index_generation"]
        assert run(1, expected)["index_generation"] == revoked["index_generation"]

        # Rebuild the exact same generation independently and compare assignments.
        shutil.rmtree(Path(root) / new["index_generation"])
        s.restart_query()
        rebuilt = run(2, corrected)
        assert rebuilt["index_generation"] == new["index_generation"] and rebuilt["groups"] == new["groups"]
        assert s.project(compact=True).strip() == "Published R3"
        assert run(3, corrected)["index_generation"] != new["index_generation"]
        return {"check": "E27", "labels": 4, "releases": [1, 2, 3], "covered": baseline["indexed_rows"],
                "verified_paired_diagnosis_ms": verified_diagnosis_ms,
                "unindexed": baseline["unindexed_rows"], "unindexed_top1_hits": nearest["tail_self_hits"],
                "plan": baseline["index_plan"], "recall_hits": baseline["recall_hits"],
                "recall_total": baseline["recall_total"]}


if __name__ == "__main__":
    print(json.dumps(smoke(), sort_keys=True))
