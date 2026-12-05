"""Kill real processes before receipt and release publication and retry through public APIs."""

import base64
from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager
from datetime import datetime, timezone
import json
from pathlib import Path
import subprocess
import sys
import time
from urllib.request import Request, urlopen
from scoped_stack import SCOPES, TOKEN, batch, event, scoped_stack
from stage_b import BIN, SUITE, ready, service, sql_admin


@contextmanager
def paused(s, binaries, name, point):
    marker = s.path / point
    env = {
        **s.env[0],
        "TRAJECTORY_TEST_PAUSE_AT": point,
        "TRAJECTORY_TEST_READY_FILE": str(marker),
    }
    with (s.path / (point + ".log")).open("w+") as log:
        proc = subprocess.Popen(
            [
                binaries / ("trajectory-" + name),
                *(["--once"] if name == "writer" else []),
            ],
            env=env,
            stdout=log,
            stderr=log,
        )

        def kill():
            deadline = time.monotonic() + 25
            while (
                not marker.exists()
                and time.monotonic() < deadline
                and proc.poll() is None
            ):
                time.sleep(0.02)
            if not marker.exists():
                log.seek(0)
                raise RuntimeError("missed " + point + " " + log.read())
            proc.kill()
            assert proc.wait(timeout=10) == -9

        try:
            if name == "ingest":
                ready(proc, env["TRAJECTORY_INGEST_ADDR"])
            yield kill
        finally:
            proc.kill()
            proc.wait(timeout=10)


def trial(binaries):
    with scoped_stack() as s:
        request = {
            "batch": batch("managed", [event("managed")]),
            "descriptor": {
                "subject": "retry",
                "policy": "fixture",
                "kind": "prompt",
                "mode": "fastcdc",
            },
            "body": base64.b64encode(b"payload before ACK" * 4000).decode(),
        }
        ingest = s.ingests[0]
        ingest.terminate()
        ingest.wait(timeout=10)
        with (
            paused(s, binaries, "ingest", "after-payload-staging") as kill,
            ThreadPoolExecutor(1) as pool,
        ):
            future = pool.submit(s.send, 0, request, True)
            kill()
            assert isinstance(future.exception(timeout=10), OSError)
        db = s.env[0]["DATABASE_URL"]
        assert sql_admin(db, "SELECT count(*) FROM receipt_batch") == "0"
        proc = s.processes.enter_context(service("trajectory-ingest", s.env[0], s.path))
        ready(proc, s.env[0]["TRAJECTORY_INGEST_ADDR"])
        receipt = s.send(0, request, True)
        assert s.send(0, request, True) == receipt

        def duration(rev, minute):
            return [
                event(
                    "move",
                    kind,
                    time=f"2026-01-01T00:{minute:02}:0{k}Z",
                    revision=rev,
                    **({"status": "ok"} if k else {}),
                )
                for k, kind in enumerate(("run.started", "run.finished"))
            ]

        s.send(0, batch("base", duration(0, 0)))
        s.project()
        query = {
            "scope": SCOPES[0],
            "run_id": "managed",
            "source_ns": "native",
            "trace_id": "trace",
            "release": 1,
        }
        assert s.api("payload", query)["body"] == request["body"]
        moved = batch("move", duration(2, 5))
        assert s.send(0, moved) == s.send(0, moved)
        s.send(0, batch("stale", duration(1, 10)))

        def population(cut):
            return [
                (row["sample_count"], row.get("p50_ns"))
                for row in s.sql(
                    f"AT RELEASE 'R{cut}' SELECT sample_count,p50_ns FROM latency_per_5m ORDER BY window_epoch_s"
                )
            ]

        original = population(1)
        for point in ["after-latency-retraction", "after-staging"]:
            with paused(s, binaries, "writer", point) as kill:
                kill()
            assert (
                sql_admin(db, "SELECT current_id FROM release_head") == "1"
                and population(1) == original
            )
        s.project()
        current = population(2)
        assert (
            original[0][0] == 1
            and abs(original[0][1] - 1e9) <= 1e7
            and current == [(0, None), *original]
        )
        s.project(compact=True)
        assert population(3) == current and population(1) == original
        otlp = json.loads((SUITE / "fixtures/otlp.json").read_bytes())
        span = otlp["resourceSpans"][0]["scopeSpans"][0]["spans"][0]
        stamp = datetime.fromtimestamp(
            int(span["startTimeUnixNano"]) // 10**9, timezone.utc
        ).isoformat()
        run = span["spanId"]
        trace = span["traceId"]
        s.send(
            0,
            batch(
                "tie",
                [
                    event(run, trace=trace, time=stamp),
                    event(run, trace=trace + "1", time=stamp),
                ],
            ),
        )
        req = Request(
            s.env[0]["TRAJECTORY_INGEST_URL"] + "/v1/traces",
            data=json.dumps(otlp).encode(),
            headers={
                "Content-Type": "application/json",
                "Authorization": "Bearer " + TOKEN,
            },
        )
        with urlopen(req, timeout=10) as reply:
            assert reply.status == 200
        s.project()
        req = {"size": 1, "cuts": {SCOPES[0]: 4}}
        page = s.api("list", req)
        s.project(compact=True)
        ties = []
        while True:
            ties.extend(
                (r["source_ns"], r["trace_id"])
                for r in page["rows"]
                if r["run_id"] == run
            )
            if not page["next_cursor"]:
                break
            page = s.api("list", {"size": 1, "cursor": page["next_cursor"]})
        assert ties == [("native", trace), ("native", trace + "1"), ("otlp", trace)]
        # Replace a predecessor table in this disposable schema with historical Lance fixtures.
        # Neither the winning runs nor the earlier release pointers are modified.
        historical = {}
        expected = [
            row
            for row in s.sql(
                "AT RELEASE 'R5' SELECT window_epoch_s,sample_count,buckets,mapping FROM latency_per_5m ORDER BY window_epoch_s"
            )
            if row["sample_count"]
        ]
        for cut, mode in [(5, "incompatible"), (7, "expired")]:
            schema = s.resources[0][2]
            assert schema.startswith("mvp_")
            table = json.loads(
                subprocess.check_output(
                    [BIN / "examples/legacy_latency_fixture", schema, mode],
                    env=s.env[0],
                )
            )
            value = json.dumps(table).replace("'", "''")
            sql_admin(
                db,
                f"UPDATE release SET tables=jsonb_set(tables, '{{latency_per_5m}}','{value}'::jsonb) WHERE id={cut}",
            )
            s.restart_query()
            prior = s.sql(f"AT RELEASE 'R{cut}' SELECT mapping FROM latency_per_5m")
            assert prior == (
                [{"mapping": "old/buckets/ms"}] if mode == "incompatible" else []
            )
            s.send(0, batch(mode, [event(mode)]))
            s.project()
            rows = s.sql(
                f"AT RELEASE 'R{cut + 1}' SELECT window_epoch_s,sample_count,buckets,mapping FROM latency_per_5m WHERE sample_count>0 ORDER BY window_epoch_s"
            )
            assert rows == expected and population(1) == original
            historical[mode] = {
                "historical_cut": cut,
                "rebuilt_cut": cut + 1,
                "windows": rows,
            }
            if mode == "incompatible":
                s.project(compact=True)
        return {
            "historical_rebuilds": historical,
            "staged_payload_recovered": True,
            "crashes": [
                "after-payload-staging",
                "after-latency-retraction",
                "after-staging",
            ],
            "old_window": original,
            "moved_windows": current,
            "source_ties": ties,
            "compacted_cut": 5,
        }


if __name__ == "__main__":
    print(json.dumps(trial(Path(sys.argv[1]))))
