"""Print the fixed parcel scenario plus a reproducible set of synthetic traces."""

import argparse
from datetime import datetime, timedelta, timezone
import json
from pathlib import Path
from random import Random

PARCEL = Path(__file__).resolve().parents[1] / "fixtures" / "parcel.json"


def trace_events(i, rng, start):
    duration_ms = rng.randint(50, 900)
    status = rng.choice(["ok", "ok", "error"])
    events = []
    for j, (kind, offset) in enumerate([
        ("run.started", 0), ("tool.started", 10),
        ("tool.finished", duration_ms), ("run.finished", duration_ms + 5),
    ]):
        timestamp = start + timedelta(milliseconds=offset)
        event = {
            "trace_id": f"generated-trace-{i}", "run_id": f"generated-run-{i}",
            "event_id": f"generated-event-{i}-{j}", "kind": kind,
            "event_time": timestamp.isoformat(timespec="milliseconds").replace("+00:00", "Z"),
        }
        if kind.startswith("tool."):
            event["attempt_id"] = f"generated-attempt-{i}"
        if kind.endswith(".finished"):
            event["status"] = status
        events.append(event)
    return events


def generate(seed, traces):
    if traces < 0:
        raise ValueError("traces must be nonnegative")
    rng = Random(seed)
    scenario = json.loads(PARCEL.read_text())
    tokens = []
    for i in range(traces):
        start = datetime(2026, 11, 20, 12, tzinfo=timezone.utc) + timedelta(seconds=i * 60)
        events = trace_events(i, rng, start)
        token = f"generated-batch-{i}"
        scenario["batches"][token] = {"partition": i % 2, "events": events}
        tokens.append(token)
    if tokens:
        rng.shuffle(tokens)
        scenario["releases"].append({"id": "R44", "send": tokens})
    return scenario


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--seed", type=int, default=42)
    parser.add_argument("--traces", type=int, default=8, help="additional traces after the parcel")
    args = parser.parse_args()
    print(json.dumps(generate(args.seed, args.traces), indent=2))
