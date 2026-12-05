//! Immutable sorted page runs. A later entry (including a tombstone) wins at a pinned release.
use anyhow::{Context, Result, ensure};
use chrono::{DateTime, Utc};
use object_store::{ObjectStore, ObjectStoreExt, path::Path};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use std::collections::BTreeMap;
use trajectory_catalog::{Catalog, IndexPage, Release};

pub const NODES: i16 = 0;
pub const ORDERED_RUNS: i16 = 2;

pub fn list_entries(scope: &trajectory_model::Scope, runs: &[Value]) -> Result<Entries> {
    let mut out = Entries::new();
    for row in runs {
        let start = match row["start_time"].as_str() {
            Some(value) => newest_first(
                value
                    .parse::<DateTime<Utc>>()?
                    .timestamp_nanos_opt()
                    .context("invalid start")?,
            ),
            None => "z".into(),
        };
        let mut key = format!("{start}!");
        for value in [
            row["run_id"].as_str(),
            Some(scope.tenant.as_str()),
            Some(scope.project.as_str()),
            row["source_ns"].as_str(),
            row["trace_id"].as_str(),
        ] {
            key.push_str(&component(value.context("missing run identity")?));
        }
        let mut value = json!({"tenant_id":scope.tenant,"project_id":scope.project});
        for name in ["run_id", "source_ns", "trace_id", "start_time", "status"] {
            value[name] = row[name].clone();
        }
        out.insert(key, value);
    }
    Ok(out)
}
pub const FAILURES: i16 = 1;
pub type Entries = BTreeMap<String, Value>;

// Hex preserves UTF-8 byte ordering. The terminator precedes every hex digit,
// so keys can contain arbitrary punctuation and prefix-related identifiers.
pub fn component(value: &str) -> String {
    format!("{}!", hex::encode(value))
}
pub fn run_key(trace: &str, source: &str, run: &str) -> String {
    format!(
        "{}{}{}0!{}",
        component(trace),
        component(source),
        component(run),
        component(run)
    )
}
pub fn newest_first(ns: i64) -> String {
    format!("{:016x}", !((ns as u64) ^ (1 << 63)))
}

pub fn entries(runs: &[Value], edges: &[Value]) -> Result<[Entries; 2]> {
    let mut nodes = Entries::new();
    let mut failed = Entries::new();
    for r in runs {
        let source = r["source_ns"].as_str().context("source")?;
        let trace = r["trace_id"].as_str().context("trace")?;
        let run = r["run_id"].as_str().context("run")?;
        let mut node = json!({"source_ns":source,"trace_id":trace,"run_id":run,"kind":"run","id":run,
            "parent_id":r["parent_run_id"],"status":r["status"],"start_time":r["start_time"],
            "end_time":r["end_time"],"failed_attempts":r["failed_attempts"],"revision":r["revision"]});
        strip_nulls(&mut node);
        nodes.insert(run_key(trace, source, run), node);
        if r["status"] == "error"
            && let Some(start) = r["start_time"].as_str()
        {
            let ns = start
                .parse::<DateTime<Utc>>()?
                .timestamp_nanos_opt()
                .context("invalid run start")?;
            let key = format!(
                "{}!{}{}{}",
                newest_first(ns),
                component(run),
                component(source),
                component(trace)
            );
            failed.insert(key, json!({"run_id":run,"start_time":start}));
        }
    }
    for r in edges.iter().filter(|r| r["kind"] == "attempt_of") {
        let id = r["from_id"].as_str().context("attempt")?;
        let mut key = String::new();
        for name in ["trace_id", "source_ns", "run_id"] {
            key.push_str(&component(r[name].as_str().context("missing node key")?));
        }
        key.push_str("1!");
        key.push_str(&component(id));
        let mut node = json!({"source_ns":r["source_ns"],"trace_id":r["trace_id"],"run_id":r["run_id"],
            "kind":"attempt","id":id,"parent_id":r["to_id"],"retry_of":r["retry_of"],
            "status":r["status"],"start_time":r["start_time"],"end_time":r["end_time"]});
        strip_nulls(&mut node);
        nodes.insert(key, node);
    }
    Ok([nodes, failed])
}
fn strip_nulls(row: &mut Value) {
    row.as_object_mut().unwrap().retain(|_, v| !v.is_null());
}

pub async fn pack(
    store: &dyn ObjectStore,
    key: String,
    kind: i16,
    old: Entries,
    mut new: Entries,
) -> Result<Vec<IndexPage>> {
    for (k, v) in old {
        match new.get(&k) {
            Some(current) if current == &v => {
                new.remove(&k);
            }
            None => {
                new.insert(k, Value::Null);
            }
            _ => {}
        }
    }
    let mut pages = Vec::new();
    let mut bytes = Vec::new();
    let mut rows = Vec::new();
    let mut size = 0;
    for (k, v) in new {
        let entry = serde_json::to_vec(&(&k, v))?;
        size += entry.len();
        rows.push((k, entry));
        if size >= 48 * 1024 || rows.len() >= 256 {
            flush_page(&key, kind, &mut bytes, &mut rows, &mut pages);
            size = 0;
        }
    }
    flush_page(&key, kind, &mut bytes, &mut rows, &mut pages);
    if !bytes.is_empty() {
        store.put(&Path::from(key), bytes.into()).await?;
    }
    Ok(pages)
}
// PostgreSQL get_bit(bytea, n) numbers bits from the low bit of each byte.
const FILTER_BYTES: usize = 256;
fn trace_bits(encoded_trace: &str) -> [i32; 4] {
    let hash = Sha256::digest(encoded_trace.as_bytes());
    std::array::from_fn(|i| {
        (u16::from_be_bytes([hash[i * 2], hash[i * 2 + 1]]) as usize % (8 * FILTER_BYTES)) as i32
    })
}
fn trace_part(key: &str) -> &str {
    key.split_once('!').expect("encoded directory key").0
}

fn flush_page(
    key: &str,
    kind: i16,
    bytes: &mut Vec<u8>,
    rows: &mut Vec<(String, Vec<u8>)>,
    pages: &mut Vec<IndexPage>,
) {
    if rows.is_empty() {
        return;
    }
    let offset = bytes.len();
    // Conservative fences also bound PostgreSQL B-tree index tuples for large IDs.
    let first = rows.first().unwrap().0.as_bytes();
    let last = rows.last().unwrap().0.as_bytes();
    let lo = first[..first.len().min(512)].to_vec();
    let mut hi = last[..last.len().min(512)].to_vec();
    if last.len() > 512 {
        hi.push(0xff);
    }
    let trace_filter = (kind == NODES).then(|| {
        let mut bits = vec![0u8; FILTER_BYTES];
        let mut previous = None;
        for (key, _) in rows.iter() {
            let trace = trace_part(key);
            if previous == Some(trace) {
                continue;
            }
            for bit in trace_bits(trace) {
                bits[bit as usize / 8] |= 1 << (bit % 8);
            }
            previous = Some(trace);
        }
        bits
    });
    for (_, row) in rows.drain(..) {
        bytes.extend(row);
        bytes.push(b'\n');
    }
    pages.push(IndexPage {
        release_id: 0,
        trace_filter,
        kind,
        lo,
        hi,
        object_key: key.to_owned(),
        byte_offset: offset as i64,
        byte_length: (bytes.len() - offset) as i64,
    });
}

pub async fn scan(
    catalog: &Catalog,
    store: &dyn ObjectStore,
    release: &Release,
    kind: i16,
    low: &str,
    high: &str,
    limit: usize,
) -> Result<Vec<(String, Value)>> {
    ensure!(limit > 0, "empty page");
    let mut winners = BTreeMap::<String, (i64, Value)>::new();
    let mut after = None;
    let trace_bits = (kind == NODES).then(|| trace_bits(trace_part(low)));
    'pages: loop {
        let pages = catalog
            .index_pages(
                release,
                kind,
                low.as_bytes(),
                high.as_bytes(),
                after.as_ref(),
                trace_bits,
            )
            .await?;
        for p in &pages {
            // Overlapping pages may contain a correction. Only stop after the next
            // lower bound is strictly past the last required live key.
            if winners
                .iter()
                .filter(|(_, (_, v))| !v.is_null())
                .nth(limit - 1)
                .is_some_and(|(k, _)| k.as_bytes() < p.lo.as_slice())
            {
                break 'pages;
            }
            let start = u64::try_from(p.byte_offset)?;
            let bytes = store
                .get_range(
                    &Path::from(p.object_key.as_str()),
                    start..start + u64::try_from(p.byte_length)?,
                )
                .await?;
            for row in serde_json::Deserializer::from_slice(&bytes).into_iter::<(String, Value)>() {
                let (k, v) = row?;
                if k.as_str() >= low
                    && k.as_str() < high
                    && winners
                        .get(&k)
                        .is_none_or(|(generation, _)| p.release_id > *generation)
                {
                    winners.insert(k, (p.release_id, v));
                }
            }
        }
        if pages.len() < trajectory_catalog::INDEX_PAGE_BATCH {
            break;
        }
        after = pages.into_iter().last();
    }
    Ok(winners
        .into_iter()
        .filter_map(|(k, (_, v))| (!v.is_null()).then_some((k, v)))
        .take(limit)
        .collect())
}
