//! Canonical logical keys for Q03 ordering and trace cursor continuation.
use anyhow::{Context, Result};
use chrono::{DateTime, Utc};
use serde_json::{Value, json};
use std::collections::BTreeMap;
use trajectory_model::Scope;

pub fn order_key(
    scope: &Scope,
    start_ns: Option<i64>,
    run: &str,
    source: &str,
    trace: &str,
) -> String {
    let start = start_ns.map(newest_first).unwrap_or_else(|| "z".into());
    let mut key = format!("{start}!");
    for part in [run, &scope.tenant, &scope.project, source, trace] {
        key.push_str(&component(part));
    }
    key
}

pub fn list_entries(scope: &Scope, runs: &[Value]) -> Result<Entries> {
    let mut out = Entries::new();
    for row in runs {
        let start = row["start_time"]
            .as_str()
            .map(|s| -> Result<i64> {
                s.parse::<DateTime<Utc>>()?
                    .timestamp_nanos_opt()
                    .context("invalid start")
            })
            .transpose()?;
        let key = order_key(
            scope,
            start,
            row["run_id"].as_str().context("missing run")?,
            row["source_ns"].as_str().context("missing source")?,
            row["trace_id"].as_str().context("missing trace")?,
        );
        let mut value = json!({"tenant_id":scope.tenant,"project_id":scope.project});
        for name in ["run_id", "source_ns", "trace_id", "start_time", "status"] {
            value[name] = row[name].clone();
        }
        out.insert(key, value);
    }
    Ok(out)
}
pub type Entries = BTreeMap<String, Value>;

// Hex preserves UTF-8 byte ordering. The terminator precedes every hex digit,
// so keys can contain arbitrary punctuation and prefix-related identifiers.
pub fn component(value: &str) -> String {
    format!("{}!", hex::encode(value))
}
/// A dense, zero-based position in one pinned trace's causal replay order.
pub fn replay_key(trace: &str, rank: u64) -> String {
    format!("{}{rank:016x}", component(trace))
}

/// A run and an attempt it owns have distinct endpoint keys. Empty attempt
/// IDs are rejected at admission, leaving the empty component for the run.
pub fn endpoint_key(
    scope: &str,
    source: &str,
    trace: &str,
    run: &str,
    attempt: Option<&str>,
) -> String {
    [scope, source, trace, run, attempt.unwrap_or_default()]
        .into_iter()
        .map(component)
        .collect()
}

pub fn newest_first(ns: i64) -> String {
    format!("{:016x}", !((ns as u64) ^ (1 << 63)))
}
