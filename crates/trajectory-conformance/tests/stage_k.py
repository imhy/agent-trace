"""Check recorded-response replay, policy and the MCP HTTP client boundary."""

import base64
import hashlib
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
import math
import os
import threading
import time
from urllib.request import Request, urlopen
from scoped_stack import SCOPES, TOKEN, batch, event, post, scoped_stack


def trial(s, repeats=3):
    live = []

    class Tool(BaseHTTPRequestHandler):
        def do_POST(self):
            live.append(self.path)
            self.send_response(200)
            self.end_headers()

        def log_message(self, *args):
            pass

    with ThreadingHTTPServer(("127.0.0.1", 0), Tool) as external:
        thread = threading.Thread(target=external.serve_forever, daemon=True)
        thread.start()
        try:
            url = f"http://127.0.0.1:{external.server_port}/tool"
            args = {"tool": url, "parameters": {"a": 1, "b": ["x"]}}
            bodies = [b"first\x00response", b"second\xffresponse"]
            for i, body in enumerate(bodies):
                row = event(
                    "run",
                    "tool.finished",
                    trace="replay",
                    attempt_id=f"a{i}",
                    status="ok",
                )
                row["event_id"] = f"call-{i}"
                s.send(
                    0,
                    {
                        "batch": batch(f"response-{i}", [row]),
                        "descriptor": {
                            "subject": f"attempt-{i}",
                            "policy": "fixture",
                            "kind": "tool_result",
                            "mode": "whole",
                        },
                        "recorded_call": {"id": "call", "arguments": args},
                        "body": base64.b64encode(body).decode(),
                    },
                    True,
                )
            s.project()
            endpoint = "http://" + s.http + "/mcp"

            def rpc(method, params=None):
                out = post(
                    endpoint,
                    {
                        "jsonrpc": "2.0",
                        "id": 1,
                        "method": method,
                        "params": params or {},
                    },
                )
                assert out["jsonrpc"] == "2.0" and out["id"] == 1, out
                return out["result"]

            def call(name, params):
                res = rpc("tools/call", {"name": name, "arguments": params})
                return json.loads(res["content"][0]["text"])

            assert (
                rpc(
                    "initialize",
                    {
                        "protocolVersion": "2025-03-26",
                        "capabilities": {},
                        "clientInfo": {"name": "fixture", "version": "1"},
                    },
                )["protocolVersion"]
                == "2025-03-26"
            )
            msg = json.dumps(
                {"jsonrpc": "2.0", "method": "notifications/initialized"}
            ).encode()
            with urlopen(
                Request(
                    endpoint,
                    data=msg,
                    headers={
                        "Authorization": "Bearer " + TOKEN,
                        "Content-Type": "application/json",
                    },
                )
            ) as resp:
                assert resp.status == 202 and resp.read() == b""
            assert {t["name"] for t in rpc("tools/list")["tools"]} == {
                "mcp_spawn_replay_sandbox",
                "replay_tool_call",
            }
            session = call(
                "mcp_spawn_replay_sandbox",
                {
                    "scope": SCOPES[0],
                    "trace_id": "replay",
                    "release": 1,
                    "source_ns": "native",
                },
            )["session"]
            s.restart_query()
            times = {"cold": [], "warm": []}
            lookup = {"cold": [], "warm": []}
            params = {
                "session": session,
                "run_id": "run",
                "attempt_id": "a0",
                "call_id": "call",
                "arguments": {"parameters": {"b": ["x"], "a": 1}, "tool": url},
            }
            cold_rounds = int(os.environ.get("REPLAY_COLD_ROUNDS", "1"))
            assert cold_rounds > 0 and repeats > 0
            for i in range(repeats + cold_rounds):
                if i < cold_rounds:
                    s.restart_query()
                for attempt, body in enumerate(bodies):
                    params["attempt_id"] = f"a{attempt}"
                    start = time.perf_counter_ns()
                    got = call("replay_tool_call", params)
                    cls = "warm" if got["cache_hit"] else "cold"
                    times[cls].append((time.perf_counter_ns() - start) / 1e6)
                    assert (
                        got["status"] == "recorded"
                        and base64.b64decode(got["body"]) == body
                    ), got
                    lookup[cls].append(got["resolved_us"] / 1000)
            assert (
                call("replay_tool_call", {**params, "arguments": {}})["status"]
                == "unmatched"
            )
            s.api(
                "payload-admin",
                {
                    "scope": SCOPES[0],
                    "subject": "attempt-1",
                    "policy": "fixture",
                    "action": "erase",
                },
            )
            assert s.api("replay-response", params)["status"] == "erased"
            s.grants[SCOPES[0]]["hidden_runs"].append("run")
            s.write_policy()
            assert call("replay_tool_call", params)["status"] == "revoked"
            assert not live

            def distributions(samples):
                return {
                    cls: {
                        f"p{q}": sorted(a)[math.ceil(q / 100 * len(a)) - 1]
                        for q in (50, 95, 99)
                    }
                    | {"n": len(a)}
                    for cls, a in samples.items()
                }

            return {
                "body_sha256": [hashlib.sha256(b).hexdigest() for b in bodies],
                "live_calls": len(live),
                "mcp_ms": distributions(times),
                "recorded_response_ms": distributions(lookup),
                "target_ms": 1,
            }
        finally:
            external.shutdown()
            thread.join()


if __name__ == "__main__":
    with scoped_stack() as s:
        print(json.dumps(trial(s, int(os.environ.get("REPLAY_REPEATS", "3")))))
