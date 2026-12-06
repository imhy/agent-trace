"""Exercise four pinned TLS implementations against a local, independently timed SSE stream."""

import hashlib
import json
import os
from pathlib import Path
import socket
import ssl
import subprocess
import threading
import time
from scoped_stack import TOKEN, batch, event, scoped_stack
from stage_b import ROOT

BIN = ROOT / "target/capture-aya"
TOOLS = ROOT / "target/capture-fixture-tools"
IMAGE = "agent-trace-capture:local"


def smoke(repeats=1, control=False):
    out = []
    with scoped_stack() as s:
        s.send(0, batch("capture-root", [event("parent", trace="capture")]))
        folder = s.path
        cert = folder / "server.pem"
        key = folder / "key.pem"
        der = folder / "server.der"
        subprocess.run(
            [
                "openssl",
                "req",
                "-x509",
                "-newkey",
                "rsa:2048",
                "-nodes",
                "-days",
                "1",
                "-subj",
                "/CN=localhost",
                "-addext",
                "subjectAltName=DNS:localhost",
                "-addext",
                "basicConstraints=critical,CA:FALSE",
                "-keyout",
                key,
                "-out",
                cert,
            ],
            check=True,
            stdout=subprocess.DEVNULL,
            stderr=subprocess.DEVNULL,
        )
        der.write_bytes(ssl.PEM_cert_to_DER_cert(cert.read_text()))
        ctx = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
        ctx.load_cert_chain(cert, key)
        native = Path("/usr/lib/x86_64-linux-gnu/libssl.so.3")
        boring = TOOLS / "usr/lib/x86_64-linux-gnu/android/libssl.so.0"
        rust = BIN / "debug/rustls-fixture"
        go = BIN / "go-fixture"
        rust_symbol = next(
            l.split()[-1]
            for l in subprocess.check_output(["nm", rust], text=True).splitlines()
            if " T " in l
            and "rustls..conn..connection..Reader" in l
            and "$GT$4read17h" in l
        )
        version = lambda cmd: subprocess.check_output(cmd, text=True).strip()
        boring_deb = next((TOOLS / "debs").glob("android-libboringssl_*deb"))
        profiles = [
            (
                "openssl",
                native,
                "SSL_read",
                version(["openssl", "version"]),
                BIN / "openssl-fixture",
            ),
            (
                "boringssl",
                boring,
                "SSL_read",
                version(["dpkg-deb", "-f", boring_deb, "Version"]),
                BIN / "boringssl-fixture",
            ),
            ("rustls", rust, rust_symbol, "0.23.46", rust),
            (
                "go",
                go,
                "crypto/tls.(*Conn).Read",
                version([TOOLS / "usr/lib/go-1.22/bin/go", "version"]),
                go,
            ),
        ]
        with subprocess.Popen(["sleep", "120"]) as other:
            try:
                cases = [
                    (round_, n, profile, enabled)
                    for round_ in range(repeats)
                    for n, profile in enumerate(profiles + [profiles[0]])
                    for enabled in ([False, True] if control else [True])
                ]
                for round_, n, (stack, obj, sym, ver, client), enabled in cases:
                    recognized = n < 4
                    profile = {
                        "stack": stack,
                        "object": str(obj),
                        "symbol": sym,
                        "version": ver,
                        "sha256": hashlib.sha256(obj.read_bytes()).hexdigest(),
                    }
                    (folder / "profile.json").write_text(json.dumps(profile))
                    times = {}
                    with socket.socket() as listener:
                        listener.bind(("127.0.0.1", 0))
                        listener.listen(1)
                        listener.settimeout(12)
                        port = listener.getsockname()[1]

                        def serve():
                            with ctx.wrap_socket(
                                listener.accept()[0], server_side=True
                            ) as conn:
                                conn.recv(4096)
                                conn.sendall(
                                    b"HTTP/1.0 200 OK\r\nContent-Type: text/event-stream\r\n\r\n: heartbeat\n\n"
                                )
                                conn.sendall(b'data: {"choices":[{"delta":')
                                time.sleep(0.035)
                                times["token"] = time.monotonic_ns()
                                conn.sendall(
                                    b'{"content":"PRIVATE_FIXTURE"}}]}\n\n'
                                    if recognized
                                    else b'{"role":"assistant"}}]}\n\n'
                                )
                                time.sleep(0.08)

                        t = threading.Thread(target=serve, daemon=True)
                        t.start()
                        address = (
                            str(port)
                            if stack in ("openssl", "boringssl")
                            else "127.0.0.1:" + str(port)
                        )
                        args = [
                            "docker",
                            "run",
                            "--rm",
                            "--network=host",
                            "--pid=host",
                            "--cap-drop=ALL",
                            *[
                                "--cap-add=" + c
                                for c in [
                                    "BPF",
                                    "PERFMON",
                                    "SYS_ADMIN",
                                    "DAC_READ_SEARCH",
                                    "SETUID",
                                    "SETGID",
                                ]
                            ],
                            "--ulimit",
                            "memlock=-1",
                            "-v",
                            f"{ROOT}:{ROOT}:ro",
                            "-w",
                            str(ROOT),
                            "-v",
                            f"{folder}:/results",
                            "-v",
                            f"{native}:{native}:ro",
                            "-v",
                            "/sys/kernel/tracing:/sys/kernel/tracing:ro",
                            "-v",
                            "/sys/kernel/btf:/sys/kernel/btf:ro",
                            "-e",
                            "TRAJECTORY_API_TOKEN",
                            "-e",
                            "GOMAXPROCS=1",
                            IMAGE,
                            "python3",
                            "tools/capture/collect.py",
                            "--engine",
                            "aya",
                            "--tls-profile",
                            "/results/profile.json",
                            "--sse-stdout",
                            "--recv-fd",
                            "-1",
                            "--trace",
                            "capture",
                            "--parent-span",
                            "parent",
                            "--ingest",
                            s.env[0]["TRAJECTORY_INGEST_URL"],
                            "--output",
                            "/results/report.json",
                            "--uid",
                            str(os.getuid()),
                            "--gid",
                            str(os.getgid()),
                            "--timeout",
                            "15",
                            "--",
                            "sh",
                            "-c",
                            'sleep .07 & (sleep .04; exit 7) & exec "$@"',
                            "client",
                            str(client),
                            address,
                            "/results/server.der"
                            if stack == "rustls"
                            else "/results/server.pem",
                        ]
                        if not enabled:
                            command = args[args.index("--") + 1 :]
                            args = [
                                "docker",
                                "run",
                                "--rm",
                                "--network=host",
                                "--cap-drop=ALL",
                                "--user",
                                f"{os.getuid()}:{os.getgid()}",
                                "-v",
                                f"{ROOT}:{ROOT}:ro",
                                "-w",
                                str(ROOT),
                                "-v",
                                f"{folder}:/results",
                                "-v",
                                f"{native}:{native}:ro",
                                "-e",
                                "GOMAXPROCS=1",
                                IMAGE,
                                "python3",
                                "crates/trajectory-conformance/tests/step39_control.py",
                                "/results/report.json",
                                *command,
                            ]
                        subprocess.run(
                            args,
                            env=dict(os.environ, TRAJECTORY_API_TOKEN=TOKEN),
                            check=True,
                            timeout=35,
                        )
                        t.join(timeout=3)
                    report = json.loads((folder / "report.json").read_text())
                    cost = {
                        k: report[k] for k in ("elapsed_ms", "cpu_s", "max_rss_kib")
                    }
                    if not enabled:
                        assert report["command_status"] == 0 and "token" in times
                        out.append(
                            {
                                "stack": stack,
                                "version": ver,
                                "capture": "off",
                                "round": round_,
                                **cost,
                            }
                        )
                        continue
                    obs = report["observations"]
                    assert report["command_status"] == report["lost"] == 0 and report[
                        "probe_version"
                    ].startswith("aya")
                    assert report["tls_profile"]["stack"] == stack
                    assert (
                        sum(row[0] == "T" for row in obs) == 1
                        and sum(row[0] == "D" for row in obs) == 1
                    ), obs
                    assert any(row[0] == "E" for row in obs) and any(
                        row[0] == "X" and row[3] == 7 << 8 and row[4] > 0 for row in obs
                    ), obs
                    assert sum(row[0] == "F" for row in obs) >= 2 and all(
                        row[2] != other.pid for row in obs
                    )
                    observed = [row[1] for row in obs if row[0] == "S"]
                    assert len(observed) == int(recognized) and all(
                        0 <= ns - times["token"] < 300_000_000 for ns in observed
                    ), (times, obs)
                    assert "PRIVATE_FIXTURE" not in json.dumps(report)
                    out.append(
                        {
                            "stack": stack,
                            "version": ver,
                            "capture": "on",
                            "round": round_,
                            **cost,
                            "events": len(obs),
                            "lost": report["lost"],
                            "tls_hits": 1,
                            "transport": 1,
                            "semantic_tokens": len(observed),
                            "error_ms": round((observed[0] - times["token"]) / 1e6, 3)
                            if observed
                            else None,
                        }
                    )
            finally:
                other.terminate()
        s.project()
        rows = s.sql("SELECT document FROM events WHERE document IS NOT NULL")
        assert all("PRIVATE_FIXTURE" not in str(r) for r in rows) and any(
            "first_token" in str(r) for r in rows
        )
    return {"check": "E28", "runs": out}


if __name__ == "__main__":
    print(json.dumps(smoke(), sort_keys=True))
