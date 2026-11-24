"""Exercise the public Stage B processes against an isolated PostgreSQL schema and real MinIO."""

import contextlib
from datetime import datetime
import json
import os
from pathlib import Path
import shutil
import socket
import subprocess
import sys
import tempfile
import time
from urllib.error import HTTPError
from urllib.parse import parse_qsl, urlencode, urlsplit, urlunsplit
from urllib.request import Request, urlopen
from uuid import uuid4

SUITE = Path(__file__).resolve().parents[1]
ROOT = SUITE.parents[1]
BIN = Path(os.environ.get("CARGO_TARGET_DIR", ROOT / "target")) / "debug"
sys.path.insert(0, str(SUITE / "tools"))
from expected import expected


def free_address():
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        return f"127.0.0.1:{sock.getsockname()[1]}"


@contextlib.contextmanager
def service(name, env, directory, *args):
    with (directory / name).open("w+") as log:
        process = subprocess.Popen([BIN / name, *args], env=env, stdout=log, stderr=log)
        try:
            yield process
        except BaseException:
            log.flush()
            log.seek(0)
            print(log.read(), file=sys.stderr)
            raise
        finally:
            process.terminate()
            process.wait(timeout=15)


def ready(process, address):
    port = int(address.rsplit(":", 1)[1])
    for _ in range(200):
        if process.poll() is not None:
            raise RuntimeError(f"service exited early with {process.returncode}")
        try:
            with socket.create_connection(("127.0.0.1", port), timeout=0.2):
                return
        except OSError:
            time.sleep(0.1)
    raise RuntimeError(f"service did not start on {address}")


def sql_admin(url, statement):
    if shutil.which("psql"):
        cmd = ["psql", url]
    elif url == "postgres://trajectory:trajectory-local@127.0.0.1:5432/trajectory":
        cmd = ["docker", "compose", "exec", "-T", "postgres", "psql", "-U", "trajectory", "-d", "trajectory"]
    else:
        raise RuntimeError("Install the PostgreSQL psql client to test a custom DATABASE_URL")
    return subprocess.check_output([*cmd, "-v", "ON_ERROR_STOP=1", "-qAtc", statement], text=True).strip()


def scenario(env, directory, schema, admin_url):
    def cli(*args):
        return json.loads(subprocess.check_output([BIN / "trajectory", *args], env=env, text=True))

    def project():
        return subprocess.check_output([BIN / "trajectory-writer", "--once"], env=env, text=True)

    fixture = json.loads((SUITE / "fixtures/parcel.json").read_text())
    oracle = expected(fixture)
    for token, batch in fixture["batches"].items():
        (directory / token).write_text(json.dumps({"batch_token": token, **batch}))
    with contextlib.ExitStack() as stack:
        for name, address in [("trajectory-ingest", "TRAJECTORY_INGEST_ADDR"),
                              ("trajectory-query", "TRAJECTORY_FLIGHT_ADDR")]:
            ready(stack.enter_context(service(name, env, directory)), env[address])
        # Body size and bearer checks must precede journal registration.
        for payload, auth, code in [(b"{}", "", 401), (b"!" * (2**21 + 1), "Bearer stage-b-test", 413)]:
            request = Request(env["TRAJECTORY_INGEST_URL"] + "/v1/batches", data=payload,
                              headers={"Authorization": auth})
            try:
                urlopen(request, timeout=5)
            except HTTPError as error:
                assert error.code == code, error
            else:
                raise AssertionError("invalid input was admitted")

        receipt = cli("send", "native", directory / "B42")
        assert receipt["partition"] == 0 and receipt["event_count"] == 5
        assert cli("send", "native", directory / "B42") == receipt
        for encoding, name in [("otlp-json", "otlp.json"), ("otlp-proto", "otlp.pb")]:
            assert cli("send", encoding, SUITE / "fixtures" / name) == {}
        assert sql_admin(admin_url, f"SELECT count(*) FROM {schema}.receipt_batch") == "3"
        assert "Published R1" in project()
        assert not project().strip()
        raw = cli("sql", "SELECT event_id, ordinal, batch_seq FROM raw_receipts "
                         "WHERE batch_token='B42' ORDER BY ordinal")
        assert raw["rows"] == [
            {"event_id": event["event_id"], "ordinal": ordinal, "batch_seq": receipt["batch_seq"]}
            for ordinal, event in enumerate(fixture["batches"]["B42"]["events"])
        ]
        failed = cli("failed", "--start", "2026-11-20T00:00:00Z", "--end", "2026-11-21T00:00:00Z")
        assert failed["release"] == "R1" and [r["run_id"] for r in failed["rows"]] == ["02"*8], failed
        first_page = cli("trace", "tr7", "--page-size", "1")
        assert first_page["release"] == "R1" and first_page["next_cursor"]
        cli("send", "native", directory / "B43")
        assert "Published R2" in project()
        second_page = cli("trace", "tr7", "--page-size", "1", "--cursor", first_page["next_cursor"])
        assert second_page["release"] == "R1" and second_page["nodes"][0]["status"] == "open", second_page

        for release, fixture_release in [("R1", "R42"), ("R2", "R43")]:
            tree = cli("trace", "tr7", "--release", release)
            root, *attempts = tree["nodes"]
            reference = oracle[fixture_release]["trace_trees"]["tr7"][0]
            assert root["id"] == reference["run_id"] and root["status"] == reference["status"]
            sql = cli("sql", f"AT RELEASE '{release}' SELECT * FROM trajectory.runs WHERE trace_id='tr7'")
            assert root["failed_attempts"] == sql["rows"][0]["failed_attempts"] == reference["failed_attempts"]
            assert [a["id"] for a in attempts] == [a["attempt_id"] for a in reference["attempts"]]
            for actual, wanted in zip(attempts, reference["attempts"]):
                assert actual["parent_id"] == root["id"] and actual["status"] == wanted["status"]
                assert actual.get("retry_of") == wanted.get("retry_of")
                for key in ("start", "end"):
                    if key in wanted:
                        assert datetime.fromisoformat(actual[key+"_time"]) == datetime.fromisoformat(wanted[key])
        for table, count in [("raw_receipts", 10), ("events", 8), ("runs", 2), ("trace_edges", 3)]:
            assert cli("sql", f"SELECT COUNT(*) AS n FROM {table}") == {"release":"R2","rows":[{"n":count}]}
        correction = fixture["batches"]["B43"]["events"][0].copy()
        correction.update(revision=1, status="ok")
        (directory / "B44").write_text(json.dumps({"batch_token":"B44", "partition":1, "events":[correction]}))
        cli("send", "native", directory / "B44")
        assert "Published R3" in project()
        assert cli("trace", "tr7")["nodes"][0]["failed_attempts"] == 0
        assert cli("trace", "tr7", "--release", "R2")["nodes"][0]["failed_attempts"] == 1
        print("Stage B passed native/OTLP receipts, sealed projection, Flight SQL, and pinned GetTrace pages.")


@contextlib.contextmanager
def isolated_stack(prefix):
    url = os.environ.get("DATABASE_URL", "postgres://trajectory:trajectory-local@127.0.0.1:5432/trajectory")
    schema = prefix + "_" + uuid4().hex
    sql_admin(url, f"CREATE SCHEMA {schema}")
    try:
        parts = urlsplit(url)
        query = urlencode([*parse_qsl(parts.query), ("options", "-csearch_path="+schema)])
        ingest, flight = free_address(), free_address()
        while flight == ingest:
            flight = free_address()
        env = dict(os.environ, DATABASE_URL=urlunsplit(parts._replace(query=query)),
                   TRAJECTORY_INGEST_ADDR=ingest, TRAJECTORY_FLIGHT_ADDR=flight,
                   TRAJECTORY_INGEST_URL="http://"+ingest, TRAJECTORY_FLIGHT_URL="http://"+flight,
                   TRAJECTORY_API_TOKEN="stage-b-test")
        with tempfile.TemporaryDirectory() as tmp:
            yield env, Path(tmp), schema, url
    finally:
        sql_admin(url, f"SET client_min_messages TO warning; DROP SCHEMA {schema} CASCADE")


if __name__ == "__main__":
    with isolated_stack("stage_b") as config:
        scenario(*config)
