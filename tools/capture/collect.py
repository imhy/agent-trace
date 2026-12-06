"""Launch an opted-in command under process and socket-timing probes; admit metadata to Agent Trace."""

import argparse
from datetime import datetime, timezone
import json
import os
from pathlib import Path
import platform
import queue
import re
import resource
import signal
import subprocess
import sys
import tempfile
import threading
import time
from urllib.request import Request, urlopen
from uuid import uuid4

PROBES = Path(__file__).with_name("process.bt")


def events(observations, root, trace, span, session, offset):
    active = {root: span}
    result = []

    def add(run, parent, kind, ns, metadata, status=None):
        seconds, nanos = divmod(ns + offset, 10**9)
        stamp = (
            datetime.fromtimestamp(seconds, timezone.utc).strftime("%Y-%m-%dT%H:%M:%S")
            + f".{nanos:09d}Z"
        )
        row = {
            "trace_id": trace,
            "event_id": f"{run}/{kind}",
            "run_id": run,
            "parent_run_id": parent,
            "event_time": stamp,
            "kind": kind,
            "document": json.dumps({"capture": metadata}),
        }
        if status:
            row["status"] = status
        result.append(row)

    parents = {}
    for record in sorted(observations, key=lambda e: e[1]):
        op, ns, *pids = record
        if op == "F":
            parent, pid = pids
            if pid in active or parent not in active:
                raise ValueError("ambiguous process lifetime")
            run = f"{session}/child/{pid}/{ns}"
            active[pid] = run
            parents[run] = active[parent]
            add(
                run,
                active[parent],
                "run.started",
                ns,
                {"event": "fork", "pid": pid, "parent_pid": parent, "monotonic_ns": ns},
            )
        elif op == "X" and pids[0] != root:
            pid = pids[0]
            run = active.pop(pid)
            add(
                run,
                parents.pop(run),
                "run.finished",
                ns,
                {"event": "exit", "pid": pid, "monotonic_ns": ns, **({"wait_status":pids[1],"exit_status":os.waitstatus_to_exitcode(pids[1]),"peak_rss_kib":pids[2]} if len(pids)==3 else {})},
                "exited",
            )
        elif op in {"D","T","S","E"}:
            label={"D":"first_transport_data","S":"first_token","T":"tls_read","E":"exec"}[op]
            run = f"{session}/{label.replace('_','-')}" + (f"/{pids[0]}/{ns}" if op=="E" else "")
            for kind, status in [("run.started", None), ("run.finished", "observed")]:
                add(
                    run,
                    span,
                    kind,
                    ns,
                    {
                        "event": label,
                        **({"fd": pids[1]} if op=="D" and len(pids)>1 else {}),
                        "pid": pids[0],
                        "monotonic_ns": ns,
                    },
                    status,
                )
    if set(active) != {root}:
        raise ValueError("missing subprocess exit")
    return result


def observe_tokens(stream, pid, observations):
    # Parse complete SSE events from the opted-in command's declared output.
    # Bound memory independently of line length. Only the timestamp leaves this function.
    pending = bytearray()
    discard = False
    observed = False
    data = []
    size = 0
    while chunk := os.read(stream.fileno(), 4096):
        if observed:
            continue
        for byte in chunk:
            if byte != 10:
                if len(pending) < 65536:
                    pending.append(byte)
                else:
                    discard = True
                continue
            line = bytes(pending).rstrip(b"\r")
            pending.clear()
            if line:
                if line.startswith(b"data:") and not discard:
                    size += len(line)
                    if size <= 65536:
                        data.append(line[5:].lstrip(b" "))
                    else:
                        discard = True
                continue
            if data and not discard:
                try:
                    record = json.loads(b"\n".join(data))
                    choices = record.get("choices") if isinstance(record, dict) else None
                    if isinstance(choices, list) and any(
                        isinstance(choice, dict) and isinstance(choice.get("delta"), dict)
                        and isinstance(choice["delta"].get("content"), str)
                        and choice["delta"]["content"] for choice in choices
                    ):
                        observations.append(["S", time.monotonic_ns(), pid])
                        observed = True
                        break
                except (ValueError, RecursionError):
                    pass
            discard = False
            data.clear()
            size = 0


def capture(args):
    capture_start=time.monotonic_ns()
    aya = args.engine == "aya"
    if aya and not args.tls_profile:
        raise ValueError("Aya requires a pinned TLS profile")
    with tempfile.TemporaryFile(mode="w+") as errors:
        rd, wr = os.pipe()
        # The child blocks before exec. Probe attachment and root identification precede its first fork.
        worker_env = {
            k: v
            for k, v in os.environ.items()
            if not k.startswith(
                ("TRAJECTORY_API_TOKEN", "TRAJECTORY_SQL_OPERATOR_TOKEN")
            )
        }
        worker = subprocess.Popen(
            [
                sys.executable,
                "-c",
                "import os,sys; fd=int(sys.argv[1]); assert os.read(fd,1)==b'1'; os.close(fd); os.execvp(sys.argv[2],sys.argv[2:])",
                str(rd),
                *args.command,
            ],
            stdout=subprocess.PIPE if aya and args.sse_stdout else None,
            pass_fds=(rd,),
            env=worker_env,
            start_new_session=True,
            user=args.uid,
            group=args.gid,
            extra_groups=[] if args.uid is not None else None,
        )
        os.close(rd)
        probe = None
        observations = []
        consumer = None
        if worker.stdout is not None:
            consumer = threading.Thread(target=observe_tokens,args=(worker.stdout,worker.pid,observations),daemon=True)
            consumer.start()
        try:
            offset = time.time_ns() - time.monotonic_ns()
            probe = subprocess.Popen(
                [args.aya_bin,str(worker.pid),str(args.recv_fd),args.bpf_object,args.tls_profile] if aya else [
                    "bpftrace",
                    "-q",
                    "-B",
                    "line",
                    str(PROBES),
                    str(worker.pid),
                    str(args.recv_fd),
                ],
                stdout=subprocess.PIPE,
                stderr=errors,
                text=True,
            )
            lines = queue.Queue()

            def pump():
                for line in probe.stdout:
                    lines.put(line.strip())
                lines.put(None)

            thread = threading.Thread(target=pump, daemon=True)
            thread.start()
            ready = False
            root_exited = False
            active = set()
            deadline = time.monotonic() + args.timeout
            while time.monotonic() < deadline:
                try:
                    line = lines.get(timeout=0.25)
                except queue.Empty:
                    continue
                if line is None:
                    errors.seek(0)
                    raise RuntimeError(args.engine + " collector stopped: " + errors.read())
                if line == "READY" and not ready:
                    ready = True
                    os.write(wr, b"1")
                    os.close(wr)
                    wr = None
                elif line.startswith(("F ", "X ", "D ", "T ", "E ")):
                    op, *values = line.split()
                    record = [op, *map(int, values)]
                    observations.append(record)
                    if op == "F":
                        active.add(record[3])
                    if op == "X":
                        if record[2] == worker.pid:
                            root_exited = True
                        else:
                            active.discard(record[2])
                if root_exited and not active:
                    break
            if not ready or not root_exited or active:
                raise RuntimeError("incomplete capture before deadline")
            rc = worker.wait(timeout=3)
        finally:
            if wr is not None:
                os.close(wr)
            if worker.poll() is None:
                try:
                    os.killpg(worker.pid, signal.SIGKILL)
                except ProcessLookupError:
                    pass
                worker.wait()
            if probe is not None and probe.poll() is None:
                probe.send_signal(signal.SIGINT)
                try:
                    probe.wait(timeout=8)
                except subprocess.TimeoutExpired:
                    probe.kill()
                    probe.wait()
        errors.seek(0)
        diagnostics = errors.read()
    if consumer is not None:
        consumer.join(timeout=3)
        if consumer.is_alive(): raise RuntimeError("SSE output did not close")
    lost = sum(map(int, re.findall(r"lost\s+(\d+)\s+events", diagnostics, flags=re.I)))
    if lost:
        raise RuntimeError(f"probe lost {lost} events")
    rows = events(
        observations, worker.pid, args.trace, args.parent_span, uuid4().hex, offset
    )
    receipts = []
    for i in range(0, len(rows), 100):
        body = json.dumps(
            {
                "batch_token": "capture/" + rows[i]["event_id"],
                "partition": 0,
                "events": rows[i : i + 100],
            }
        ).encode()
        request = Request(
            args.ingest.rstrip("/") + "/v1/batches",
            data=body,
            headers={
                "Authorization": "Bearer " + os.environ["TRAJECTORY_API_TOKEN"],
                "Content-Type": "application/json",
            },
        )
        with urlopen(request, timeout=30) as reply:
            receipts.append(json.load(reply))
    own=resource.getrusage(resource.RUSAGE_SELF)
    child=resource.getrusage(resource.RUSAGE_CHILDREN)
    return {
        "cpu_s":own.ru_utime+own.ru_stime+child.ru_utime+child.ru_stime,
        "max_rss_kib":max(own.ru_maxrss,child.ru_maxrss),
        "elapsed_ms":(time.monotonic_ns()-capture_start)/1e6,
        "kernel": platform.release(),
        "probe_version": "aya-0.14.0" if aya else subprocess.check_output(["bpftrace", "-V"], text=True).strip(),
        "tls_profile": {k:v for k,v in json.loads(Path(args.tls_profile).read_text()).items() if k in ("stack","sha256","version")} if aya else None,
        "observations": observations,
        "receipts": receipts,
        "root_pid": worker.pid,
        "lost": lost,
        "command_status": rc,
        "capabilities": next(
            l.strip()
            for l in Path("/proc/self/status").read_text().splitlines()
            if l.startswith("CapEff:")
        ),
    }


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--engine", choices=["aya","bpftrace"], default="bpftrace")
    parser.add_argument("--aya-bin", default="target/capture-aya/debug/trajectory-aya")
    parser.add_argument("--bpf-object", default="target/capture-aya/probes.o")
    parser.add_argument("--tls-profile")
    parser.add_argument("--sse-stdout", action="store_true",help="Observe recognized streaming delta events from the launched client's stdout")
    parser.add_argument("--trace", required=True)
    parser.add_argument("--parent-span", required=True)
    parser.add_argument("--ingest", required=True)
    parser.add_argument("--output", type=Path, required=True)
    parser.add_argument(
        "--recv-fd",
        type=int,
        default=2147483647,
        help="Permitted socket FD in the launched process",
    )
    parser.add_argument("--uid", type=int)
    parser.add_argument("--gid", type=int)
    parser.add_argument("--timeout", type=float, default=120)
    parser.add_argument("command", nargs=argparse.REMAINDER)
    args = parser.parse_args()
    if args.command[:1] == ["--"]:
        args.command = args.command[1:]
    if not args.command:
        parser.error("supply the command to capture after --")
    report = capture(args)
    if os.geteuid() == 0 and args.uid is not None:
        os.setgroups([])
        if args.gid is not None:
            os.setgid(args.gid)
        os.setuid(args.uid)
    args.output.write_text(json.dumps(report, indent=2) + "\n")
    return report["command_status"]


if __name__ == "__main__":
    sys.exit(main())
