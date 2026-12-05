"""Isolated real admission, writer, and query services for the scoped MVP fixtures."""

from contextlib import ExitStack, contextmanager
import hashlib
import json
import os
from pathlib import Path
import subprocess
from urllib.error import HTTPError
from urllib.request import Request, urlopen

from stage_b import BIN, free_address, isolated_stack, ready, service

SCOPES = ["acme/red", "acme/blue", "acme/private"]
TOKEN = "fixture-reader"
OPERATOR = "fixture-sql-operator"


def digest(data):
    return hashlib.sha256(data).hexdigest()


def post(url, value, token=TOKEN):
    data = json.dumps(value, separators=(",", ":"), ensure_ascii=False).encode()
    req = Request(
        url,
        data=data,
        headers={
            "Content-Type": "application/json",
            "Authorization": "Bearer " + token,
        },
    )
    try:
        with urlopen(req, timeout=60) as response:
            return json.load(response)
    except HTTPError as exc:
        raise Rejected(exc.code, exc.read().decode()) from exc


class Rejected(Exception):
    pass


def rejects(fn, *args, **kwargs):
    try:
        fn(*args, **kwargs)
    except Rejected as exc:
        assert 400 <= exc.args[0] < 500, exc
        return str(exc)
    raise AssertionError("request unexpectedly succeeded")


def event(
    run, kind="run.started", *, trace="trace", time="2026-01-01T00:00:00Z", **attrs
):
    return {
        "event_id": run + "/" + kind,
        "kind": kind,
        "trace_id": trace,
        "run_id": run,
        "event_time": time,
        **attrs,
    }


def batch(token, events):
    return {"batch_token": token, "partition": 0, "events": events}


class Stack:
    def __init__(self, resources, stack, scopes):
        self.scopes = scopes
        self.resources = resources
        self.env = [r[0] for r in resources]
        self.path = resources[0][1]
        self.policy_file = self.path / "policy.json"
        self.http = free_address()
        self.processes = stack
        self.ingests = []
        self.query = None
        self.grants = {
            scope: {
                "paths": [["output"], ["service"], ["error"]],
                "hidden_runs": ["hidden"],
                "write": True,
                "manage": True,
            }
            for scope in scopes[:2]
        }
        self.write_policy()
        projects = self.path / "projects.json"
        projects.write_text(
            json.dumps(
                {s: env["DATABASE_URL"] for s, env in zip(scopes[1:], self.env[1:])}
            )
        )
        for scope, (env, folder, _, _) in zip(scopes, resources):
            env.update(
                TRAJECTORY_SCOPE=scope,
                TRAJECTORY_POLICY_FILE=str(self.policy_file),
                TRAJECTORY_SQL_OPERATOR_TOKEN=OPERATOR,
                TRAJECTORY_COST_CACHE_SIZE="1",
                TOKIO_WORKER_THREADS="2",
            )
            proc = stack.enter_context(service("trajectory-ingest", env, folder))
            ready(proc, env["TRAJECTORY_INGEST_ADDR"])
            self.ingests.append(proc)
        self.env[0].update(
            TRAJECTORY_HTTP_ADDR=self.http, TRAJECTORY_PROJECTS_FILE=str(projects)
        )
        self.restart_query()

    def write_policy(self):
        rules = {
            digest(TOKEN.encode()): self.grants,
            digest(b"red-only"): {self.scopes[0]: self.grants.get(self.scopes[0], {})},
            digest(b"private-writer"): {self.scopes[2]: {"write": True}},
        }
        tmp = self.policy_file.with_suffix(".tmp")
        tmp.write_text(json.dumps(rules))
        os.replace(tmp, self.policy_file)

    def restart_query(self):
        if self.query:
            self.query.terminate()
            self.query.wait(timeout=10)
        self.query = self.processes.enter_context(
            service("trajectory-query", self.env[0], self.path)
        )
        ready(self.query, self.http)

    def api(self, operation, value, token=TOKEN):
        return post(
            "http://" + self.http + "/v1/investigate/" + operation, value, token
        )

    def send(self, index, input_batch, managed=False):
        return post(
            self.env[index]["TRAJECTORY_INGEST_URL"]
            + ("/v1/payload-batches" if managed else "/v1/batches"),
            input_batch,
            TOKEN if index < 2 else "private-writer",
        )

    def project(self, index=0, compact=False):
        return subprocess.check_output(
            [BIN / "trajectory-writer", "--compact" if compact else "--once"],
            env=self.env[index],
            text=True,
        )

    def sql(self, statement, index=0):
        return json.loads(
            subprocess.check_output(
                [BIN / "trajectory", "sql", statement],
                text=True,
                env={**self.env[index], "TRAJECTORY_API_TOKEN": OPERATOR},
            )
        )["rows"]


@contextmanager
def scoped_stack(scopes=SCOPES):
    with ExitStack() as cleanup:
        resources = [cleanup.enter_context(isolated_stack("mvp")) for _ in scopes]
        yield Stack(resources, cleanup, scopes)
