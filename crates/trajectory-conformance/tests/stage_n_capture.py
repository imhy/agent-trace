"""Identify and run Stage N's opt-in capture fixtures on their Linux worker."""

import hashlib
import json
import os
from pathlib import Path
import platform
import shlex
import subprocess

from stage_b import BIN, ROOT


def sha(path):
    with path.open("rb") as stream:
        return hashlib.file_digest(stream, "sha256").hexdigest()


def worker_command(script, *args, repeats=None):
    """Run inside the worker checkout so Docker bind mounts and loopback agree."""
    root = os.environ.get("MVP_CAPTURE_ROOT", "agent-trace")
    command = f"cd {shlex.quote(root)} && "
    if env_file := os.environ.get("MVP_CAPTURE_ENV_FILE"):
        command += f"set -a && . {shlex.quote(env_file)} && set +a && "
    program = ["python3", f"crates/trajectory-conformance/tests/{script}", *args]
    if repeats is not None:
        program = ["env", f"CAPTURE_REPEATS={int(repeats)}", *program]
    ssh = ["ssh", "-o", "BatchMode=yes"]
    if config := os.environ.get("MVP_CAPTURE_SSH_CONFIG"):
        ssh += ["-F", config]
    return [*ssh, "--", os.environ["MVP_CAPTURE_HOST"], command + "exec " + shlex.join(program)]


def shared_inputs():
    paths = {
        f"target/debug/{name}": BIN / name
        for name in ("trajectory", "trajectory-ingest", "trajectory-writer", "trajectory-query")
    }
    tests = ("capture_workload", "stage_b", "scoped_stack", "stage_j", "step39",
             "step39_control", "blueprint_bench", "stage_n_capture")
    for name in tests:
        path = f"crates/trajectory-conformance/tests/{name}.py"
        paths[path] = ROOT / path
    for path in ("crates/trajectory-conformance/tools/expected.py", "tools/capture/collect.py",
                 "tools/capture/process.bt", "dev/capture/Dockerfile"):
        paths[path] = ROOT / path
    return {key: sha(path) for key, path in paths.items()}


def local_identity():
    suite = ROOT / "target/capture-fixture-tools"
    fixture = ROOT / "target/capture-aya"
    artifacts = [fixture / name for name in ("probes.o", "go-fixture", "boringssl-fixture",
                 "openssl-fixture", "debug/trajectory-aya", "debug/rustls-fixture")]
    artifacts += [suite / "usr/lib/x86_64-linux-gnu/android/libssl.so.0",
                  Path("/usr/lib/x86_64-linux-gnu/libssl.so.3")]
    image = json.loads(subprocess.check_output(
        ["docker", "image", "inspect", "agent-trace-capture:local"]
    ))[0]
    return {
        "kernel": platform.release(), "architecture": platform.machine(),
        "image": image["Id"], "shared_inputs": shared_inputs(),
        "capture_sha256": {p.name: sha(p) for p in artifacts},
    }


def identity():
    if not os.environ.get("MVP_CAPTURE_HOST"):
        return local_identity()
    remote = json.loads(subprocess.check_output(worker_command("stage_n_capture.py"), text=True))
    coordinator = shared_inputs()
    if remote["shared_inputs"] != coordinator:
        different = sorted(k for k in coordinator if remote["shared_inputs"].get(k) != coordinator[k])
        raise ValueError(f"capture worker candidate differs from coordinator: {different}")
    return remote


if __name__ == "__main__":
    print(json.dumps(local_identity(), sort_keys=True))
