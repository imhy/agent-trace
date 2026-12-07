"""Q15 repeated delivery, asynchronous scoring, pinned exports and recovery."""
import json
import time
from concurrent.futures import ThreadPoolExecutor

from stage_b import sql_admin
from scoped_stack import Rejected, batch, event, rejects, scoped_stack


def smoke():
    with scoped_stack() as stack:
        scope = stack.scopes[0]
        finished = lambda run, status, revision=0: event(
            run, "run.finished", status=status, revision=revision
        )
        receipt = stack.send(0, batch("base", [finished("a", "error"), finished("b", "ok"),
                                     finished("hidden", "error")]))
        assert stack.project().strip() == "Published R1"
        case = dict(scope=scope, name="errors", version=1, release=1)
        spec = dict(filter={"run": {"status": "error"}}, count_above=0,
                    feedback_key="quality", evaluator={"kind": "status", "scores": {"error": 1}},
                    queue=True, notify=True)

        def save(case, spec):
            return stack.api("save-rule", {**case, "spec": spec})

        def read(op, case, **args):
            return stack.api("monitor-" + op, {**case, **args})

        def wait_for_cut(case):
            deadline = time.monotonic() + 25
            while True:
                try:
                    return read("panel", case)
                except Rejected as exc:
                    if "evaluation pending" not in str(exc) or time.monotonic() >= deadline:
                        raise
                    time.sleep(0.15)

        save(case, spec)
        save(case, spec)
        rejects(save, case, {**spec, "count_above": 2})
        with ThreadPoolExecutor(3) as pool:
            attempts = list(pool.map(lambda _: read("sync", case), range(3)))
        first = attempts[0]
        assert all(panel == first for panel in attempts)
        assert first["matched"] == 1 and first["transition"] == "firing"
        score, = first["evaluations"]
        assert (score["run_id"], score["feedback_key"], score["outcome"], score["score"]) == (
            "a", "quality", "scored", 1)
        assert sorted(action["action"] for action in first["actions"]) == ["notify", "review"]
        review, = read("review", case)["actions"]
        assert review["subject"]["run_id"] == "a"
        assert review["evaluation"]["evaluation_key"] == score["evaluation_key"]
        export = read("export", case)
        assert [row["run_id"] for row in export["rows"]] == ["a"]
        notice, = [a for a in read("outbox", case)["actions"] if a["action"] == "notify"]
        key = notice["action_key"]
        failure = read("delivery", case, action_key=key, error="temporary delivery failure")
        assert failure["attempts"] == 1 and not failure["delivered"]
        ack = read("delivery", case, action_key=key)
        assert ack["attempts"] == 2 and ack["delivered"]
        assert read("delivery", case, action_key=key) == ack

        failed = {**case, "name": "unmapped"}
        save(failed, {**spec, "evaluator": {"kind": "status", "scores": {}}})
        audit, = read("sync", failed)["evaluations"]
        assert audit["outcome"] == "failed" and audit["error"] and audit.get("score") is None
        rejects(read, "delivery", failed, action_key=key)
        delayed = {**case, "name": "deferred"}
        save(delayed, {**spec, "evaluator": {"kind": "deferred"}})
        pending, = read("sync", delayed)["evaluations"]
        assert pending["outcome"] == "pending" and pending.get("score") is None
        evaluation = pending["evaluation_key"]
        with ThreadPoolExecutor(2) as pool:
            replies = list(pool.map(lambda _: read("feedback", delayed, evaluation_key=evaluation,
                                                   score=0.75), range(2)))
        assert replies[0] == replies[1] == read("panel", delayed)
        completed, = replies[0]["evaluations"]
        assert completed["outcome"] == "scored" and completed["score"] == 0.75
        rejects(read, "feedback", delayed, evaluation_key=evaluation, error="different outcome")

        # A second rule tracks successful runs across both cuts. The original review
        # admission for b remains in its queue when a joins it.
        other = {**case, "name": "successful"}
        save(other, {**spec, "filter": {"run": {"status": "ok"}},
                     "evaluator": {"kind": "status", "scores": {"ok": 1}}})
        read("sync", other)
        queue_before, = read("review", other)["actions"]
        stack.send(0, batch("correction", [finished("a", "ok", 1)]))
        assert stack.project().strip() == "Published R2"
        second_cut = {**case, "release": 2}
        recovery = wait_for_cut(second_cut)
        assert recovery["transition"] == "recovery" and recovery["matched"] == 0
        assert recovery["previous_execution"] == first["execution_key"]
        assert recovery == read("sync", second_cut)
        assert [a["action"] for a in recovery["actions"]] == ["notify"]
        assert not read("export", second_cut)["rows"] and not read("review", second_cut)["actions"]
        second_other = {**other, "release": 2}
        active = wait_for_cut(second_other)
        assert active["transition"] == "active" and active["matched"] == 2
        assert [a["subject"]["run_id"] for a in active["actions"]] == ["a"]
        queue = {a["subject"]["run_id"]: a for a in read("review", second_other)["actions"]}
        assert set(queue) == {"a", "b"} and queue["b"]["action_key"] == queue_before["action_key"]
        new_version = {**case, "version": 2, "release": 2}
        save(new_version, {**spec, "filter": {"run": {"status": "ok"}}, "count_above": 5})
        assert read("sync", new_version)["transition"] == "quiet"
        stack.project(compact=True)
        assert wait_for_cut({**new_version, "release": 3})["transition"] == "quiet"
        rejects(read, "sync", {**case, "release": 3})
        stack.restart_query()
        assert read("export", case) == export
        assert read("panel", delayed)["evaluations"] == [completed]
        rejects(read, "panel", {**case, "scope": stack.scopes[2]})

        def catalog_pin():
            query = """SELECT json_build_object('cut',r.input_cut,'pin',m.output_table,
                'execution',m.execution_key,'actions',(SELECT json_agg(json_build_array(action_key,delivered,attempts)
                    ORDER BY action_key) FROM monitor_outbox WHERE execution_key=m.execution_key))
                FROM release r JOIN monitor_run m ON m.release_id=r.id WHERE m.rule_name='errors'
                AND m.rule_version=1 AND r.id=1"""
            return json.loads(sql_admin(stack.env[0]["DATABASE_URL"], query))
        original = catalog_pin()
        assert original["cut"][receipt["partition"]] == receipt["batch_seq"] + 1
        assert original["execution"] == first["execution_key"] and sorted(row[0] for row in original["actions"]) == sorted(
            action["action_key"] for action in first["actions"])
        with stack.restored_catalog():
            restored = catalog_pin()
            assert restored == original
            assert read("export", case) == export
            assert read("sync", second_cut) == recovery
            assert read("delivery", case, action_key=key) == ack
            assert read("panel", delayed)["evaluations"] == [completed]
            assert catalog_pin() == restored
            stack.grants[scope]["hidden_runs"].append("a")
            stack.write_policy()
            assert read("export", case)["rows"] == []
            stack.grants[scope]["hidden_runs"].remove("a")
            stack.write_policy()
        grants = stack.grants[scope]
        grants["manage"] = False
        stack.write_policy()
        rejects(read, "delivery", case, action_key=key)
        rejects(read, "feedback", delayed, evaluation_key=evaluation, score=0.75)
        rejects(save, {**case, "name": "denied"}, spec)
        grants["hidden_runs"].append("a")
        stack.write_policy()
        assert read("export", case)["rows"] == []
        masked = read("panel", case)
        assert masked["transition"] == "suppressed" and masked["matched"] == 0
        assert not masked["evaluations"] and not masked["actions"]
        assert not read("review", case)["actions"]

        return dict(family="Q15", fixture="query_monitor.py", scope=scope, caller="fixture-reader",
                    rule=case, specification=spec, execution=first["execution_key"],
                    redeliveries=len(attempts), evaluation=score, review=review["action_key"],
                    firing=notice["action_key"], delivery=ack, pinned_export=export,
                    restored_catalog=dict(pin=restored,export_digest=export["sha256"],redelivery=ack),
                    recovery=recovery, failed=audit, deferred=completed, revoked=masked)


if __name__ == "__main__":
    print(json.dumps(smoke(), sort_keys=True))
