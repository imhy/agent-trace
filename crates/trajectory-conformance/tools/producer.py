"""Replay native fixture batches and journal each send and observed outcome as JSONL."""

import argparse
from datetime import datetime, timezone
from http.client import HTTPException
import json
import os
from pathlib import Path
from urllib.error import HTTPError
from urllib.request import Request, urlopen
from uuid import uuid4


def record(ledger, **fields):
    fields["time"] = datetime.now(timezone.utc).isoformat()
    ledger.write(json.dumps(fields) + "\n")
    ledger.flush()
    os.fsync(ledger.fileno())


def submit(request):
    try:
        try:
            response = urlopen(request, timeout=15)
        except HTTPError as error:
            response = error
        with response:
            status, body = response.status, response.read()
    except (OSError, HTTPException) as error:
        return {"kind": "unknown_outcome", "detail": str(error)}

    if not 200 <= status < 300:
        return {"kind": "http_error", "http_status": status, "response": body.decode(errors="replace")}
    try:
        receipt = json.loads(body)
        if not isinstance(receipt, dict) or not receipt:
            raise ValueError("Expected a nonempty JSON receipt")
    except ValueError as error:
        return {"kind": "unknown_outcome", "http_status": status, "detail": str(error),
                "response": body.decode(errors="replace")}
    return {"kind": "receipt", "http_status": status, "receipt": receipt}


def replay(scenario, endpoint, ledger_path):
    failed = 0
    run = uuid4().hex
    attempt = 0
    headers = {"Content-Type": "application/json"}
    if token := os.environ.get("TRAJECTORY_API_TOKEN"):
        headers["Authorization"] = "Bearer " + token
    with ledger_path.open("a") as ledger:
        for release in scenario["releases"]:
            for batch_token in release["send"]:
                attempt += 1
                batch = {"batch_token": batch_token, **scenario["batches"][batch_token]}
                request = Request(endpoint, data=json.dumps(batch).encode(), headers=headers)
                key = {"producer_run": run, "attempt": attempt}
                record(ledger, **key, kind="send", release=release["id"], batch=batch)
                outcome = submit(request)
                record(ledger, **key, **outcome)
                if outcome["kind"] != "receipt":
                    failed += 1
    return failed


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("scenario", type=Path)
    parser.add_argument("--endpoint", required=True)
    parser.add_argument("--ledger", required=True, type=Path)
    args = parser.parse_args()
    raise SystemExit(bool(replay(json.loads(args.scenario.read_text()), args.endpoint, args.ledger)))
