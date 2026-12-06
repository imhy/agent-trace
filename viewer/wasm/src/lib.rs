//! Browser-owned Arrow batches and bounded, iterative trace layout.
use arrow_array::{Array, RecordBatch, StringArray};
use arrow_ipc::reader::StreamReader;
use serde_json::{Value, json};
use std::{cell::RefCell, collections::HashMap, io::Cursor};

#[derive(Default)]
struct Viewer {
    input: Vec<u8>,
    output: Vec<u8>,
    pages: Vec<RecordBatch>,
    nodes: Vec<(usize, usize)>,
    visible: Vec<u32>,
    depths: Vec<u32>,
    xs: Vec<f32>,
    colors: Vec<f32>,
    instances: Vec<f32>,
    text_len: usize,
}
thread_local! {static VIEW:RefCell<Viewer>=RefCell::new(Viewer::default());}

fn field<'a>(page: &'a RecordBatch, row: usize, name: &str) -> Option<&'a str> {
    let array = page
        .column_by_name(name)?
        .as_any()
        .downcast_ref::<StringArray>()?;
    (!array.is_null(row)).then(|| array.value(row))
}
impl Viewer {
    fn ingest(&mut self) -> Result<(), String> {
        let reader =
            StreamReader::try_new(Cursor::new(&self.input), None).map_err(|e| e.to_string())?;
        let pages: Vec<_> = reader
            .collect::<Result<_, _>>()
            .map_err(|e| e.to_string())?;
        for p in &pages {
            for col in [
                "tenant_id",
                "project_id",
                "source_ns",
                "trace_id",
                "run_id",
                "kind",
                "id",
                "parent_id",
                "retry_of",
                "status",
                "start_time",
                "end_time",
            ] {
                let c = p.column_by_name(col).ok_or("missing trace column")?;
                if !c.as_any().is::<StringArray>() {
                    return Err(format!("invalid type for {col}"));
                }
            }
        }
        for page in pages {
            let index = self.pages.len();
            self.nodes.extend((0..page.num_rows()).map(|i| (index, i)));
            self.pages.push(page);
        }
        Ok(())
    }
    fn layout(&mut self) {
        let n = self.nodes.len();
        let mut parents = vec![None; n];
        // Attempt IDs can repeat in other runs. Parent links refer to run IDs.
        let mut run_index = HashMap::new();
        for (i, &(p, r)) in self.nodes.iter().enumerate() {
            let page = &self.pages[p];
            let f = |k| field(page, r, k).unwrap_or("");
            if f("kind") == "run" {
                run_index.insert(
                    (
                        f("tenant_id"),
                        f("project_id"),
                        f("source_ns"),
                        f("trace_id"),
                        f("run_id"),
                    ),
                    i,
                );
            }
        }
        for (i, &(p, r)) in self.nodes.iter().enumerate() {
            let page = &self.pages[p];
            let f = |k| field(page, r, k).unwrap_or("");
            if let Some(parent) = field(page, r, "parent_id") {
                parents[i] = run_index
                    .get(&(
                        f("tenant_id"),
                        f("project_id"),
                        f("source_ns"),
                        f("trace_id"),
                        parent,
                    ))
                    .copied();
            }
        }
        let mut depths = vec![0; n];
        let mut state = vec![0u8; n];
        for i in 0..n {
            if state[i] == 2 {
                continue;
            }
            let mut path = Vec::new();
            let mut at = Some(i);
            while let Some(node) = at {
                if state[node] != 0 {
                    break;
                }
                state[node] = 1;
                path.push(node);
                at = parents[node];
            }
            if let Some(node) = at
                && state[node] == 1
            {
                // A cycle has no root. Put its members at depth zero; retain their edges for inspection.
                while let Some(k) = path.pop() {
                    state[k] = 2;
                    if k == node {
                        break;
                    }
                }
            }
            while let Some(k) = path.pop() {
                depths[k] = parents[k].map_or(0, |p| depths[p] + 1);
                state[k] = 2;
            }
        }
        self.xs = depths
            .iter()
            .map(|d| 18.0 + 15.0 * (*d).min(14) as f32)
            .collect();
        #[cfg(target_arch = "wasm32")]
        unsafe {
            layout_simd(&depths, &mut self.xs);
        }
        self.colors = self
            .nodes
            .iter()
            .map(|&(p, r)| {
                let page = &self.pages[p];
                if matches!(field(page, r, "status"), Some("error" | "timeout")) {
                    2.0
                } else if field(page, r, "kind") == Some("attempt") {
                    1.0
                } else {
                    0.0
                }
            })
            .collect();
        self.depths = depths;
    }
    fn select(&mut self, filter: &str) {
        self.visible.clear();
        for (index, &(p, r)) in self.nodes.iter().enumerate() {
            if ["id", "kind", "status", "parent_id"]
                .iter()
                .any(|k| field(&self.pages[p], r, k).is_some_and(|s| s.contains(filter)))
            {
                self.visible.push(index as u32);
            }
        }
    }
    fn node(&self, index: usize) -> Value {
        let Some(&(p, r)) = self.nodes.get(index) else {
            return Value::Null;
        };
        let page = &self.pages[p];
        let mut value = json!({"depth":self.depths.get(index).copied().unwrap_or(0)});
        for f in page.schema().fields() {
            if let Some(v) = field(page, r, f.name()) {
                value[f.name()] = json!(v);
            }
        }
        value
    }
}
#[cfg(target_arch = "wasm32")]
#[target_feature(enable = "simd128")]
unsafe fn layout_simd(depths: &[u32], xs: &mut [f32]) {
    use std::arch::wasm32::*;
    for (d, x) in depths.chunks_exact(4).zip(xs.chunks_exact_mut(4)) {
        let depth = unsafe { v128_load(d.as_ptr().cast()) };
        let coord = f32x4_add(
            f32x4_splat(18.),
            f32x4_mul(
                f32x4_splat(15.),
                f32x4_convert_u32x4(u32x4_min(depth, u32x4_splat(14))),
            ),
        );
        unsafe {
            v128_store(x.as_mut_ptr().cast(), coord);
        }
    }
}
#[unsafe(no_mangle)]
pub extern "C" fn instances(
    first: usize,
    end: usize,
    step: f32,
    offset: f32,
    selected: u32,
) -> *const f32 {
    VIEW.with_borrow_mut(|v| {
        v.instances.clear();
        let end = end.min(v.visible.len());
        for pos in first.min(end)..end {
            let i = v.visible[pos] as usize;
            v.instances.extend([
                v.xs[i],
                (pos - first) as f32 * step + step * 0.5 - offset,
                v.colors[i],
                if selected == i as u32 { 1. } else { 0. },
            ]);
        }
        v.instances.as_ptr()
    })
}
#[unsafe(no_mangle)]
pub extern "C" fn text_ptr(i: usize, col: usize) -> *const u8 {
    VIEW.with_borrow_mut(|v| {
        let text = v
            .nodes
            .get(i)
            .and_then(|&(p, r)| field(&v.pages[p], r, if col == 0 { "id" } else { "status" }))
            .unwrap_or("");
        v.text_len = text.len();
        text.as_ptr()
    })
}
#[unsafe(no_mangle)]
pub extern "C" fn text_len() -> usize {
    VIEW.with_borrow(|v| v.text_len)
}
#[unsafe(no_mangle)]
pub extern "C" fn clear() {
    VIEW.with_borrow_mut(|v| *v = Viewer::default());
}
#[unsafe(no_mangle)]
pub extern "C" fn buffer(size: usize) -> *mut u8 {
    VIEW.with_borrow_mut(|v| {
        v.input.resize(size, 0);
        v.input.as_mut_ptr()
    })
}
#[unsafe(no_mangle)]
pub extern "C" fn ingest() -> i32 {
    VIEW.with_borrow_mut(|v| match v.ingest() {
        Ok(()) => 0,
        Err(e) => {
            v.output = e.into_bytes();
            -1
        }
    })
}
#[unsafe(no_mangle)]
pub extern "C" fn layout() {
    VIEW.with_borrow_mut(Viewer::layout)
}
#[unsafe(no_mangle)]
pub extern "C" fn select() -> usize {
    VIEW.with_borrow_mut(|v| {
        let filter = String::from_utf8_lossy(&v.input).into_owned();
        v.select(&filter);
        v.visible.len()
    })
}
#[unsafe(no_mangle)]
pub extern "C" fn visible() -> *const u32 {
    VIEW.with_borrow(|v| v.visible.as_ptr())
}
#[unsafe(no_mangle)]
pub extern "C" fn depths() -> *const u32 {
    VIEW.with_borrow(|v| v.depths.as_ptr())
}
#[unsafe(no_mangle)]
pub extern "C" fn count() -> usize {
    VIEW.with_borrow(|v| v.nodes.len())
}
#[unsafe(no_mangle)]
pub extern "C" fn inspect(index: usize) -> *const u8 {
    VIEW.with_borrow_mut(|v| {
        v.output = v.node(index).to_string().into_bytes();
        v.output.as_ptr()
    })
}
#[unsafe(no_mangle)]
pub extern "C" fn output() -> *const u8 {
    VIEW.with_borrow(|v| v.output.as_ptr())
}
#[unsafe(no_mangle)]
pub extern "C" fn output_len() -> usize {
    VIEW.with_borrow(|v| v.output.len())
}
