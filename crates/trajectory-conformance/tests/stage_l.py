"""Operate the shipped viewer in real Chrome using its visible form and controls."""

import json
import math
import os
from pathlib import Path
import select
import signal
import subprocess
import time
from scoped_stack import SCOPES, TOKEN, batch, event, scoped_stack


def hardware_renderer(backend, metrics):
    """Use the adapter that drew the frame, even on hosts with several devices."""
    device = metrics.get("device", "").lower()
    if not device or any(name in device for name in ("swiftshader", "software", "llvmpipe", "lavapipe")):
        return False
    if backend == "webgpu":
        adapter = metrics.get("adapter", {})
        return adapter.get("fallback") is False and bool(adapter.get("vendor") or adapter.get("description"))
    return backend == "webgl2" and device not in {"webkit webgl", "webgl2"}


def frame_intervals_us(timestamps_ms):
    # requestAnimationFrame supplies millisecond timestamps on a microsecond grid.
    # Subtract integer clock ticks so an exact 16.8 ms frame stays on the boundary.
    ticks = [round(timestamp * 1000) for timestamp in timestamps_ms]
    return [end - start for start, end in zip(ticks, ticks[1:])]


class Browser:
    def __init__(self):
        self.proc = subprocess.Popen(
            ["node", Path(__file__).with_name("browser.mjs")],
            text=True,
            start_new_session=True,
            stdin=subprocess.PIPE,
            stdout=subprocess.PIPE,
        )
        self.host = self.read()
        self.peak_rss_kib = 0
        self.sample_time = 0

    def read(self):
        if not select.select([self.proc.stdout], [], [], 120)[0]:
            raise TimeoutError("Chrome fixture timed out")
        line = self.proc.stdout.readline()
        if not line:
            raise RuntimeError("Browser controller exited")
        reply = json.loads(line)
        if "error" in reply:
            raise RuntimeError(reply["error"])
        return reply

    def send(self, data):
        self.proc.stdin.write(json.dumps(data) + "\n")
        self.proc.stdin.flush()
        return self.read().get("value")

    def js(self, code):
        return self.send({"eval": code})

    def sample_rss(self):
        if time.monotonic() - self.sample_time < 0.25:
            return
        self.sample_time = time.monotonic()
        remaining = [self.host["pid"]]
        seen = set()
        total = 0
        while remaining:
            pid = remaining.pop()
            if pid in seen:
                continue
            seen.add(pid)
            try:
                status = Path(f"/proc/{pid}/status").read_text()
                total += int(
                    next(
                        line
                        for line in status.splitlines()
                        if line.startswith("VmRSS:")
                    ).split()[1]
                )
                remaining.extend(
                    map(
                        int,
                        Path(f"/proc/{pid}/task/{pid}/children").read_text().split(),
                    )
                )
            except (FileNotFoundError, ProcessLookupError, StopIteration):
                pass
        self.peak_rss_kib = max(total, self.peak_rss_kib)

    def wait(self, expr, seconds=300):
        deadline = time.monotonic() + seconds
        while time.monotonic() < deadline:
            self.sample_rss()
            value = self.js(expr)
            if value:
                return value
            time.sleep(0.025)
        raise TimeoutError(expr + " " + str(self.js("document.body.innerText")))

    def open(self, s, trace, size=256):
        backend=os.environ.get("TRAJECTORY_TEST_RENDERER") or "canvas"
        self.send({"url": f"http://{s.http}/viewer?page_size={size}&renderer={backend}"})
        self.wait(
            "document.readyState==='complete' && document.querySelector('#open')?.tagName==='FORM'"
        )
        values = {"token": TOKEN, "scope": SCOPES[0], "trace": trace}
        self.js(
            "(()=>{const f=document.querySelector('#open');for(const [k,v] of Object.entries("
            + json.dumps(values)
            + "))f.elements[k].value=v;f.requestSubmit();})()"
        )

    def close(self):
        self.proc.stdin.close()
        try:
            self.proc.wait(timeout=15)
        except subprocess.TimeoutExpired:
            # Chrome may still be awaiting a frame on a suspended display.
            # Terminate only the controller and children in this fixture's session.
            os.killpg(self.proc.pid, signal.SIGTERM)
            try:
                self.proc.wait(timeout=5)
            except subprocess.TimeoutExpired:
                os.killpg(self.proc.pid, signal.SIGKILL)
                self.proc.wait()


def trial(s, large=0):
    root, child = "a-root", "c-child"
    rows = [
        event(root, trace="view"),
        event(root, "tool.started", trace="view", attempt_id="one"),
        {
            **event(
                root, "tool.started", trace="view", attempt_id="two", retry_of="one"
            ),
            "event_id": "retry",
        },
        event(child, "run.finished", trace="view", status="ok", parent_run_id=root),
        event(
            "hidden", "run.finished", trace="view", status="error", parent_run_id=root
        ),
    ]
    s.send(0, batch("viewer", rows))
    s.project()
    b = Browser()
    try:
        start = time.perf_counter()
        b.open(s, "view", 2)
        b.wait(
            "statusText().includes('2 visible nodes')".replace(
                "statusText()", "document.getElementById('status').textContent"
            )
        )
        assert b.js("document.getElementById('next').disabled") == False
        s.send(
            0, batch("correct-view", [{**rows[3], "revision": 1, "status": "error"}])
        )
        s.project()
        b.js("document.getElementById('all').click()")
        b.wait(
            "document.getElementById('status').textContent.includes('4 visible nodes')"
        )
        expected = [
            (root, None, None),
            ("one", root, None),
            ("two", root, "one"),
            (child, root, None),
        ]
        gpu_mode=os.environ.get("TRAJECTORY_TEST_RENDERER")
        if gpu_mode:
            b.wait("window.trajectoryViewerMetrics.draws>0",seconds=20)
            before=b.js("window.trajectoryViewerMetrics")
            assert before["inspections"]==0 and before["uploaded"]>0 and before["backend"]==gpu_mode and not before.get("error"),before
        actual = []
        for i in range(4):
            detail = b.js(
                f"""(()=>{{const c=document.getElementById('chart'),p=c.getBoundingClientRect();c.dispatchEvent(new MouseEvent('click',{{clientY:p.top+{i * 29 + 12}}}));return Object.fromEntries([...document.querySelectorAll('#detail dt')].map(e=>[e.textContent,e.nextSibling.textContent]));}})()"""
            )
            actual.append(
                (detail["id"], detail.get("parent_id"), detail.get("retry_of"))
            )
            if detail["id"] == child:
                assert detail["status"] == "ok"
        assert actual == expected
        if gpu_mode:
            metrics=b.js("window.trajectoryViewerMetrics")
            assert metrics["inspections"]==4 and metrics["transport"]==metrics["wasmCopies"] and metrics["ipcRaw"]>0,metrics
        b.js(
            "const filt=document.getElementById('filter');filt.value='c-child';filt.dispatchEvent(new Event('input'))"
        )
        assert "1 visible nodes" in b.js(
            "document.getElementById('status').textContent"
        )
        b.open(s, "view", 1)
        b.wait("!document.getElementById('next').disabled")
        s.grants[SCOPES[0]]["hidden_runs"].append(child)
        s.write_policy()
        b.js("document.getElementById('next').click()")
        b.wait("document.getElementById('status').textContent.includes('denied')")
        result = {
            "browser": b.host,
            "nodes": actual,
            "cut": 1,
            "revoked_page_denied": True,
        }
        if gpu_mode:
            result["renderer"]=metrics
        if large:
            cadence = b.js("""(async()=>{
                const sample = async()=>{
                    const times=[];
                    for (let i=0;i<31;i++) times.push(await new Promise(requestAnimationFrame));
                    return times;
                };
                return Promise.race([sample(),new Promise(r=>setTimeout(()=>r(null),4000))]);
            })()""")
            if not cadence:
                raise RuntimeError("Browser display is suspended; the frame trial needs an active compositor")
            idle_us = sorted(frame_intervals_us(cadence))
            result["idle_frame_p95_ms"] = idle_us[math.ceil(0.95 * len(idle_us)) - 1] / 1000
            trace = "large"
            for off in range(0, large, 500):
                rows = [
                    event(
                        f"span-{i:06}",
                        trace=trace,
                        parent_run_id=f"span-{(i - 1) // 2:06}" if i else None,
                    )
                    for i in range(off, min(off + 500, large))
                ]
                s.send(0, batch(f"viewer-{off}", rows))
            s.project()
            begin = time.perf_counter()
            b.open(s, trace)
            b.wait(
                "document.getElementById('status').textContent.includes('256 visible nodes')"
            )
            first = (time.perf_counter() - begin) * 1000
            b.js("document.getElementById('all').click()")
            b.wait(
                f"document.getElementById('status').textContent.includes('{large:,} visible nodes')",
                seconds=1800,
            )
            full = (time.perf_counter() - begin) * 1000
            stats = b.js("""(async () => {
                const timestamps = [];
                const scroll = document.getElementById('scroll');
                for (let i = 0; i < 181; i++) {
                    timestamps.push(await new Promise(requestAnimationFrame));
                    scroll.scrollTop = 5000 + i * 27;
                    if (i % 30 === 0) scroll.dispatchEvent(new WheelEvent('wheel', {
                        deltaY: i % 60 === 0 ? 1 : -1, ctrlKey: true, cancelable: true
                    }));
                }
                return {timestamps, js_heap: performance.memory?.usedJSHeapSize || null,
                    wasm_bytes: Number(scroll.dataset.wasmBytes), viewport: [innerWidth, innerHeight],
                    pixel_ratio: devicePixelRatio};
            })()""")
            intervals_us = frame_intervals_us(stats.pop("timestamps"))
            ordered_us = sorted(intervals_us)
            target_us = 1_000_000 / 60
            result.update(
                spans=large,
                sampled_peak_browser_tree_rss_kib=b.peak_rss_kib,
                target_fps=60,
                measured_fps=1_000_000 * len(intervals_us) / sum(intervals_us),
                first_page_ms=first,
                complete_ms=full,
                frame_time_ms={
                    f"p{q}": ordered_us[math.ceil(q / 100 * len(ordered_us)) - 1] / 1000
                    for q in (50, 95, 99)
                },
                frame_intervals_us=intervals_us,
                frames=len(intervals_us),
                dropped_frames=sum(max(0, round(us / target_us) - 1) for us in intervals_us),
                **stats,
            )
            if gpu_mode:result["renderer"]=b.js("window.trajectoryViewerMetrics")
        return result
    finally:
        b.close()


if __name__ == "__main__":
    with scoped_stack() as s:
        print(json.dumps(trial(s, int(os.environ.get("VIEWER_SPANS", "0")))))
