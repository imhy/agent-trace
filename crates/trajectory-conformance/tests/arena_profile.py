"""Measure the scored E23 gateway during matching interleaved reads and revisions."""
import json
import os
import signal
import subprocess
from contextlib import contextmanager
from unittest.mock import patch

from scoped_stack import OPERATOR, batch, scoped_stack
from stage_b import BIN, free_address, ready
from stage_e import cli


@contextmanager
def profiled_gateway(stack, mode):
    address = free_address()
    env = dict(stack.env[0], TRAJECTORY_FLIGHT_ADDR=address,
               TRAJECTORY_FLIGHT_URL="http://" + address, TRAJECTORY_API_TOKEN=OPERATOR)
    # This instance serves Flight. The regular fixture already owns the HTTP port.
    env.pop("TRAJECTORY_HTTP_ADDR", None)
    output = stack.path / f"dhat-{mode}.json"
    log = stack.path / f"dhat-{mode}.log"
    command = ["valgrind", "--tool=dhat", f"--mode={mode}", "--num-callers=2",
               f"--dhat-out-file={output}", BIN / "trajectory-query"]
    with log.open("w") as stream, subprocess.Popen(command, env=env, stdout=stream, stderr=stream) as proc:
        try:
            ready(proc, address)
            yield env, output
        finally:
            if proc.poll() is None:
                proc.terminate()
            try:
                proc.wait(timeout=90)
            except subprocess.TimeoutExpired:
                proc.kill()
                proc.wait()
                raise
            if proc.returncode not in (0, -signal.SIGTERM):
                raise RuntimeError(f"DHAT {mode} gateway exited {proc.returncode}: {log.read_text()[-1600:]}")


def interleave(stack, env, rows, live, rounds, page_size):
    count = len(rows)
    expected_ids = {row["run_id"] for row in rows}
    starting_total = sum(row["cost_units"] for row in rows)
    samples = []
    for revision in range(1, rounds + 1):
        current = "LIVE" if live else f"R{revision}"
        first = cli(env, "trace", "active", "--release", current, "--page-size", str(page_size))
        pinned = first["release"]
        if live:
            assert pinned.startswith("L") and pinned[1:].isdigit()
        else:
            assert pinned == current

        corrected = dict(rows[0], revision=revision, cost_units=revision)
        stack.send(0, batch(f"correction-{revision}", [corrected]))
        sealed = f"R{revision + 1}"
        assert stack.project().strip() == "Published " + sealed

        second = cli(env, "trace", "active", "--cursor", first["next_cursor"], "--page-size", str(page_size))
        assert second["release"] == pinned
        ids = [node["id"] for page in (first, second) for node in page["nodes"]]
        assert len(set(ids)) == len(ids) == min(2 * page_size, count)
        assert set(ids) <= expected_ids
        totals = []
        for cut, expected in [(pinned, starting_total + revision - 1),
                              ("LIVE" if live else sealed, starting_total + revision)]:
            query = (f"AT RELEASE '{cut}' SELECT count(*) AS n, sum(cost_units) AS total "
                     "FROM runs WHERE trace_id='active'")
            answer = cli(env, "sql", query)["rows"]
            assert answer == [{"n": count, "total": expected}], (cut, answer, expected)
            totals.append(answer[0]["total"])
        samples.append({"revision": revision, "pinned": pinned, "resumed_ids": ids,
                        "previous_total": totals[0], "current_total": totals[1]})
    return samples


def compare(rows, rounds, page_size):
    version = subprocess.check_output(["valgrind", "--version"], text=True).strip()
    arms = []
    reference = None
    for live in (False, True):
        for mode in ("heap", "copy"):
            with patch.dict(os.environ, TRAJECTORY_HOT_ARENA="on"), scoped_stack() as stack:
                for start in range(0, len(rows), 128):
                    stack.send(0, batch(f"seed-{start}", rows[start:start + 128]))
                assert stack.project().strip() == "Published R1"
                with profiled_gateway(stack, mode) as (env, output):
                    samples = interleave(stack, env, rows, live, rounds, page_size)
                data = json.loads(output.read_bytes())
            assert data["mode"] == mode and data["dhatFileVersion"] == 2
            calls = sum(point["tbk"] for point in data["pps"])
            size = sum(point["tb"] for point in data["pps"])
            assert calls > 0 and size > 0
            totals = ({"allocation_calls": calls, "allocated_bytes": size} if mode == "heap"
                      else {"copy_calls": calls, "copied_bytes": size})
            observations = [(s["resumed_ids"], s["previous_total"], s["current_total"]) for s in samples]
            if reference is None:
                reference = observations
            assert observations == reference, (live, mode)
            arms.append({"source": "live" if live else "sealed", "mode": mode, **totals, "reads": samples})
    return {
        "profiler": version,
        "boundary": "isolated Flight gateway process from startup through the last response and termination",
        "heap": "DHAT heap allocation calls and requested bytes",
        "copy": "bytes and calls seen by DHAT copy-function interceptors, including memcpy and memmove",
        "variants": arms,
    }
