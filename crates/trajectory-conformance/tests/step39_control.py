"""Run the same opted-in command without probes. Discard its content and report process cost."""

import json
from pathlib import Path
import resource
import subprocess
import sys
import time

start = time.monotonic_ns()
rc = subprocess.run(sys.argv[2:], stdout=subprocess.DEVNULL).returncode
r = resource.getrusage(resource.RUSAGE_CHILDREN)
own = resource.getrusage(resource.RUSAGE_SELF)
Path(sys.argv[1]).write_text(
    json.dumps(
        {
            "command_status": rc,
            "elapsed_ms": (time.monotonic_ns() - start) / 1e6,
            "cpu_s": r.ru_utime + r.ru_stime + own.ru_utime + own.ru_stime,
            "max_rss_kib": max(r.ru_maxrss, own.ru_maxrss),
        }
    )
)
raise SystemExit(rc)
