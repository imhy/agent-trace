import {renderer} from '/viewer/gpu.js';
const el = (id) => document.getElementById(id);
const form = el("open"),
  canvas = el("chart"),
  scroll = el("scroll"),
  ctx = canvas.getContext("2d");
const decoder = new TextDecoder(),
  encoder = new TextEncoder();
let wasm,
  session,
  cursor = null,
  sequence = 0,
  selected = -1,
  count = 0,
  step = 29,
  loading = false,
  frame = 0;
const nodes = new Map();
const mode=new URLSearchParams(location.search).get("renderer")||"canvas";
const metrics={backend:mode,draws:0,uploaded:0,gpuBytes:0,transport:0,wasmCopies:0,ipcRaw:0,inspections:0};
window.trajectoryViewerMetrics=metrics;
let gpuCanvas,gpuPaint;
el("renderer").value=mode;
el("renderer").onchange=()=>{
  const url=new URL(location.href);url.searchParams.set("renderer",el("renderer").value);location.assign(url);
};
async function setupGPU(){
  if(mode==="canvas")return;
  if(!["webgl2","webgpu"].includes(mode))throw Error("Unknown renderer");
  gpuCanvas=document.createElement("canvas");
  Object.assign(gpuCanvas.style,{position:"absolute",left:"0",width:"100%",pointerEvents:"none"});
  canvas.before(gpuCanvas);canvas.style.zIndex="1";
  gpuPaint=await renderer(mode,gpuCanvas,metrics);
}
const ready = WebAssembly.instantiateStreaming(
  fetch("/viewer/viewer.wasm"),
  {},
).then(async result=>{wasm=result.instance.exports;await setupGPU();});
function message(text) {
  el("status").textContent = text;
}
function buttons() {
  el("next").disabled = el("all").disabled = loading || !cursor;
}
function input(bytes) {
  const ptr = wasm.buffer(bytes.length);
  new Uint8Array(wasm.memory.buffer, ptr, bytes.length).set(bytes);
}
function output(ptr) {
  return decoder.decode(
    new Uint8Array(wasm.memory.buffer, ptr, wasm.output_len()),
  );
}
function node(i) {
  if (!nodes.has(i)) {
    metrics.inspections++;
    const n = JSON.parse(output(wasm.inspect(i)));
    if (nodes.size > 512) nodes.clear();
    nodes.set(i, n);
  }
  return nodes.get(i);
}
function details(i) {
  selected = i;
  const panel = el("detail");
  panel.replaceChildren();
  if (i >= 0) {
    for (const [k, v] of Object.entries(node(i))) {
      const term = document.createElement("dt"),
        value = document.createElement("dd");
      term.textContent = k;
      value.textContent = v;
      panel.append(term, value);
    }
  }
  draw();
}
function update() {
  input(encoder.encode(el("filter").value));
  count = wasm.select();
  scroll.dataset.wasmBytes = String(wasm.memory.buffer.byteLength);
  el("space").style.height =
    Math.max(0, count * step - scroll.clientHeight) + "px";
  message(
    session.scope +
      " · " +
      session.trace_id +
      " · R" +
      session.release +
      " · " +
      count.toLocaleString() +
      " visible nodes",
  );
  draw();
}
function draw() {
  if (!frame) frame = requestAnimationFrame(paint);
}
function paint() {
  frame = 0;
  const w = scroll.clientWidth,
    h = scroll.clientHeight,
    dpr = devicePixelRatio;
  if (
    canvas.width !== Math.round(w * dpr) ||
    canvas.height !== Math.round(h * dpr)
  ) {
    canvas.width = Math.round(w * dpr);
    canvas.height = Math.round(h * dpr);
    canvas.style.height = h + "px";
  }
  ctx.setTransform(dpr, 0, 0, dpr, 0, 0);
  if(gpuPaint){
    gpuCanvas.style.top=scroll.scrollTop+"px";gpuCanvas.style.height=h+"px";
    if(gpuCanvas.width!==canvas.width||gpuCanvas.height!==canvas.height){gpuCanvas.width=canvas.width;gpuCanvas.height=canvas.height;}
    ctx.clearRect(0,0,w,h);
    const first=Math.min(count,Math.floor(scroll.scrollTop/step)),end=Math.min(count,first+Math.ceil(h/step)+1);
    const ptr=wasm.instances(first,end,step,scroll.scrollTop-first*step,selected);
    const view=new Float32Array(wasm.memory.buffer,ptr,(end-first)*4);
    gpuPaint(view,w,h,step);
    const ids=new Uint32Array(wasm.memory.buffer,wasm.visible()+4*first,end-first);
    ctx.font='13px "IBM Plex Mono", monospace';ctx.textBaseline="middle";
    for(let j=0;j<ids.length;j++){
      const label=col=>{const ptr=wasm.text_ptr(ids[j],col);return decoder.decode(new Uint8Array(wasm.memory.buffer,ptr,wasm.text_len()));};
      ctx.fillStyle="#dfebef";ctx.fillText(label(0),view[j*4]+16,view[j*4+1],Math.max(20,w-view[j*4]-130));
      ctx.fillStyle="#a5bac6";ctx.fillText(label(1),w-88,view[j*4+1]);
    }
    return;
  }
  ctx.fillStyle = "#162027";
  ctx.fillRect(0, 0, w, h);
  if (!wasm || !count) return;
  const first = Math.floor(scroll.scrollTop / step),
    end = Math.min(count, first + Math.ceil(h / step) + 1);
  if (first >= end) return;
  const visible = new Uint32Array(
    wasm.memory.buffer,
    wasm.visible() + 4 * first,
    end - first,
  ).slice();
  ctx.font = '13px "IBM Plex Mono", monospace';
  ctx.textBaseline = "middle";
  for (let j = 0; j < visible.length; j++) {
    const i = visible[j],
      n = node(i),
      y = (first + j) * step - scroll.scrollTop,
      mid = y + step / 2;
    const x = 18 + Math.min(n.depth, 14) * 15;
    if (i === selected) {
      ctx.fillStyle = "#253d49";
      ctx.fillRect(0, y, w, step);
    }
    ctx.strokeStyle = "#30424d";
    ctx.beginPath();
    ctx.moveTo(0, y + step - 0.5);
    ctx.lineTo(w, y + step - 0.5);
    ctx.stroke();
    if (n.depth) {
      ctx.beginPath();
      ctx.moveTo(x - 9, y);
      ctx.lineTo(x - 9, mid);
      ctx.lineTo(x, mid);
      ctx.stroke();
    }
    ctx.fillStyle = ["error", "timeout"].includes(n.status)
      ? "#f6997e"
      : n.kind === "attempt"
        ? "#dabc87"
        : "#80d6c3";
    ctx.fillRect(x, mid - 4, 8, 8);
    ctx.fillStyle = "#dfebef";
    ctx.fillText(n.id, x + 16, mid, Math.max(20, w - x - 130));
    ctx.fillStyle = "#a5bac6";
    ctx.fillText(n.status || n.kind, w - 88, mid);
  }
}
async function page(gen) {
  const payload = { ...session, page_size: session.size || 256, cursor };
  if(mode!=="canvas")payload.compression="lz4";
  delete payload.token;
  delete payload.size;
  const response = await fetch("/v1/trace/arrow", {
    method: "POST",
    headers: {
      "Content-Type": "application/json",
      Authorization: "Bearer " + session.token,
    },
    body: JSON.stringify(payload),
  });
  if (!response.ok)
    throw Error(
      "Trace page denied or unavailable (HTTP " + response.status + ").",
    );
  const bytes = new Uint8Array(await response.arrayBuffer());
  if (gen !== sequence) return;
  input(bytes);
  metrics.transport+=bytes.byteLength;metrics.wasmCopies+=bytes.byteLength;metrics.ipcRaw+=Number(response.headers.get("x-ipc-raw-bytes"))||bytes.byteLength;
  if (wasm.ingest() !== 0) throw Error(output(wasm.output()));
  cursor = response.headers.get("x-next-cursor");
  session.release = Number(response.headers.get("x-release"));
}
async function load(all) {
  if (loading || !session) return;
  const gen = sequence;
  loading = true;
  buttons();
  try {
    let nextLayout = wasm.count() * 2;
    do {
      await page(gen);
      if (gen !== sequence) return;
      if (!all || !cursor || wasm.count() >= nextLayout) {
        wasm.layout();
        nodes.clear();
        update();
        nextLayout = Math.max(wasm.count() * 2, 1);
      }
    } while (all && cursor);
  } catch (error) {
    if (gen === sequence) {
      cursor = null;
      wasm.clear();
      count = 0;
      nodes.clear();
      details(-1);
      message(error.message);
    }
  } finally {
    if (gen === sequence) {
      loading = false;
      buttons();
    }
  }
}
form.onsubmit = async (e) => {
  e.preventDefault();
  const gen = ++sequence;
  try {
    await ready;
    if (gen !== sequence) return;
    const data = new FormData(form);
    session = {
      scope: data.get("scope"),
      trace_id: data.get("trace"),
      token: data.get("token"),
      release: data.get("release") ? Number(data.get("release")) : null,
      size:
        Number(new URLSearchParams(location.search).get("page_size")) || 256,
    };
    wasm.clear();
    nodes.clear();
    cursor = null;
    count = 0;
    loading = false;
    scroll.scrollTop = 0;
    details(-1);
    message("Loading trace…");
    await load(false);
  } catch (error) {
    message(error.message);
  }
};
el("next").onclick = () => load(false);
el("all").onclick = () => load(true);
el("filter").oninput = () => {
  if (session && wasm) {
    scroll.scrollTop = 0;
    update();
  }
};
scroll.addEventListener("scroll", draw, { passive: true });
scroll.addEventListener(
  "wheel",
  (e) => {
    if (e.ctrlKey || e.metaKey) {
      e.preventDefault();
      step = Math.max(18, Math.min(62, step - Math.sign(e.deltaY) * 3));
      if (session) update();
    }
  },
  { passive: false },
);
canvas.onclick = (e) => {
  const row = Math.floor(
    (scroll.scrollTop + e.clientY - canvas.getBoundingClientRect().top) / step,
  );
  if (row < count)
    details(new Uint32Array(wasm.memory.buffer, wasm.visible(), count)[row]);
};
canvas.onkeydown = (e) => {
  if (count && ["ArrowDown", "ArrowUp"].includes(e.key)) {
    e.preventDefault();
    const ids = new Uint32Array(wasm.memory.buffer, wasm.visible(), count);
    const at = Math.max(
      0,
      Math.min(
        count - 1,
        ids.indexOf(selected) + (e.key === "ArrowDown" ? 1 : -1),
      ),
    );
    scroll.scrollTop = at * step;
    details(ids[at]);
  }
};
new ResizeObserver(draw).observe(scroll);
