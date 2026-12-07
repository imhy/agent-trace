// Exchange local JSON lines with the Python fixture over Chrome's DevTools Protocol.
import { spawn } from "node:child_process";
import { mkdtemp, readFile, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { createInterface } from "node:readline";
const gpuProfile = process.env.TRAJECTORY_BROWSER_GPU || "headless";
if (!["hardware", "headless"].includes(gpuProfile)) {
  throw Error("TRAJECTORY_BROWSER_GPU must be hardware or headless");
}
const hardware = gpuProfile === "hardware";
const chromeFlags = hardware
  ? ["--enable-gpu", ...(process.platform === "linux" ? ["--enable-features=Vulkan"] : [])]
  : ["--headless", ...(process.env.TRAJECTORY_TEST_RENDERER ? ["--enable-unsafe-swiftshader"] : [])];
if (hardware && process.env.TRAJECTORY_BROWSER_ANGLE) {
  chromeFlags.push("--use-gl=angle", "--use-angle=" + process.env.TRAJECTORY_BROWSER_ANGLE);
}
if (process.env.TRAJECTORY_TEST_RENDERER) chromeFlags.push("--enable-unsafe-webgpu");
const dir = await mkdtemp(join(tmpdir(), "trajectory-chrome-"));
const proc = spawn(
  process.env.CHROME || "google-chrome",
  [
    ...chromeFlags,
    "--disable-extensions",
    "--disable-background-networking",
    "--no-first-run",
    "--no-default-browser-check",
    "--remote-debugging-port=0",
    "--window-size=1280,900",
    "--user-data-dir=" + dir,
    "about:blank",
  ],
  { stdio: "ignore" },
);
const delay = (ms) => new Promise((r) => setTimeout(r, ms));
async function connection(url) {
  const sock = new WebSocket(url),
    pending = new Map();
  let seq = 0;
  await new Promise((ok, bad) => {
    sock.onopen = ok;
    sock.onerror = bad;
  });
  sock.onmessage = (e) => {
    const m = JSON.parse(e.data),
      p = pending.get(m.id);
    if (!p) return;
    pending.delete(m.id);
    m.error ? p.reject(Error(m.error.message)) : p.resolve(m.result);
  };
  return (method, params = {}) =>
    new Promise((resolve, reject) => {
      const id = ++seq;
      pending.set(id, { resolve, reject });
      sock.send(JSON.stringify({ id, method, params }));
    });
}
try {
  let info;
  for (let i = 0; i < 200; i++) {
    try {
      info = (await readFile(join(dir, "DevToolsActivePort"), "utf8")).split(
        "\n",
      );
      break;
    } catch {
      if (proc.exitCode !== null)
        throw Error("Chromium exited " + proc.exitCode);
      await delay(100);
    }
  }
  if (!info) throw Error("DevTools endpoint did not start");
  const root = await connection("ws://127.0.0.1:" + info[0] + info[1]);
  const tabs = await (
    await fetch("http://127.0.0.1:" + info[0] + "/json/list")
  ).json();
  const call = await connection(
    tabs.find((t) => t.type === "page").webSocketDebuggerUrl,
  );
  await call("Runtime.enable");
  await call("Performance.enable");
  // Browser infobars and window decorations differ by backend on Linux.
  await call("Emulation.setDeviceMetricsOverride", {
    width: 1280, height: 720, deviceScaleFactor: 1, mobile: false,
  });
  const hw = await root("SystemInfo.getInfo"),
    version = await root("Browser.getVersion");
  console.log(
    JSON.stringify({
      pid: proc.pid,
      chrome: version.product,
      gpu: hw.gpu.devices.map((d) => d.deviceString),
      gpuDevices: hw.gpu.devices,
      gpuProfile,
      chromeFlags,
    }),
  );
  for await (const line of createInterface({ input: process.stdin })) {
    try {
      const req = JSON.parse(line);
      if (req.url) {
        await call("Page.navigate", { url: req.url });
        console.log("{}");
        continue;
      }
      const r = await call("Runtime.evaluate", {
        expression: req.eval,
        returnByValue: true,
        awaitPromise: true,
      });
      if (r.exceptionDetails)
        throw Error(
          r.exceptionDetails.exception?.description || r.exceptionDetails.text,
        );
      console.log(JSON.stringify({ value: r.result.value ?? null }));
    } catch (e) {
      console.log(JSON.stringify({ error: e.message }));
    }
  }
  await root("Browser.close");
} finally {
  if (proc.exitCode === null) {
    proc.kill();
    await Promise.race([new Promise((r) => proc.on("exit", r)), delay(2500)]);
  }
  await rm(dir, {
    recursive: true,
    force: true,
    maxRetries: 5,
    retryDelay: 200,
  });
}
