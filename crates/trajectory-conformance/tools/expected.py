"""Compute expected rows from the fixture inputs at each named release."""

import argparse
from datetime import datetime, timezone
import json
from pathlib import Path


def project(events):
    runs = {}
    attempts = {}
    for event in sorted(events, key=lambda e: (datetime.fromisoformat(e["event_time"]), e["event_id"])):
        trace, run = event["trace_id"], event["run_id"]
        row = runs.setdefault((trace, run), {
            "trace_id": trace, "run_id": run, "status": "open", "failed_attempts": 0,
        })
        kind = event["kind"]
        if kind in ("tool.started", "tool.finished"):
            attempt = event["attempt_id"]
            row = attempts.setdefault((trace, run, attempt), {"attempt_id": attempt, "status": "open"})
            if "retry_of" in event:
                row["retry_of"] = event["retry_of"]
        elif kind not in ("run.started", "run.finished"):
            raise ValueError(f"Unknown fixture event kind {kind!r}")
        if kind.endswith(".started"):
            row["start"] = event["event_time"]
        else:
            row.update(end=event["event_time"], status=event["status"])

    children = {}
    errors = {}
    for (trace, run, _), attempt in sorted(attempts.items()):
        children.setdefault((trace, run), []).append(attempt)
        if "end" in attempt:
            end = datetime.fromisoformat(attempt["end"]).astimezone(timezone.utc)
            window = end.replace(minute=(end.minute // 5) * 5, second=0, microsecond=0)
            key = window.isoformat().replace("+00:00", "Z")
            failed = int(attempt["status"] in ("error", "timeout"))
            errors[key] = errors.get(key, 0) + failed
            runs[trace, run]["failed_attempts"] += failed

    trees = {}
    for (trace, run), row in sorted(runs.items()):
        trees.setdefault(trace, []).append({**row, "attempts": children.get((trace, run), [])})
    return {
        "runs": [runs[key] for key in sorted(runs)],
        "trace_trees": trees,
        "tool_errors_per_5m": dict(sorted(errors.items())),
    }


def expected(scenario):
    events = {}
    releases = {}
    for release in scenario["releases"]:
        for token in release["send"]:
            for event in scenario["batches"][token]["events"]:
                key = (event["trace_id"], event["event_id"])
                old = events.get(key)
                revision = event.get("revision", 0)
                if old is None or revision > old.get("revision", 0):
                    events[key] = event
                elif revision == old.get("revision", 0) and old != event:
                    raise ValueError(f"Conflicting fixture event {key}")
        releases[release["id"]] = project(events.values())
    return releases


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("scenario", type=Path)
    args = parser.parse_args()
    print(json.dumps(expected(json.loads(args.scenario.read_text())), indent=2))
