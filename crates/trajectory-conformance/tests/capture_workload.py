"""Instrumented fixture, also runnable without tracing for the overhead control."""

import json
import os
from pathlib import Path
import resource
import socket
import subprocess
import sys
import time


def main(file):
    cpu_start = time.process_time_ns()
    first = subprocess.Popen([sys.executable, "-c", "import time;time.sleep(.12)"])
    second = subprocess.Popen([sys.executable, "-c", "import time;time.sleep(.08)"])
    client, server = socket.socketpair()
    with client, server:
        os.dup2(client.fileno(), 81)
        with socket.socket(fileno=81) as permitted:
            server.sendall(b"headers")
            assert permitted.recv(7) == b"headers"
            first_bytes = time.monotonic_ns()
            time.sleep(0.025)
            server.sendall(b"token")
            assert permitted.recv(5) == b"token"
            first_token = time.monotonic_ns()
    first.wait()
    second.wait()
    children = resource.getrusage(resource.RUSAGE_CHILDREN)
    cpu_ms = (time.process_time_ns() - cpu_start) / 1e6 + (
        children.ru_utime + children.ru_stime
    ) * 1000
    Path(file).write_text(
        json.dumps(
            {
                "workload_cpu_ms": cpu_ms,
                "root": os.getpid(),
                "children": [first.pid, second.pid],
                "first_data": first_bytes,
                "first_sdk_token": first_token,
            }
        )
    )


if __name__ == "__main__":
    main(sys.argv[1])
