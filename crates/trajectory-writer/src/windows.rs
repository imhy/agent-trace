//! Five-minute UTC windows over effective terminal tool attempts.
use anyhow::{Context, Result};
use chrono::{DateTime, Utc};
use serde_json::{Value, json};
use std::collections::{BTreeMap, BTreeSet};

type Attempt<'a> = (&'a str, &'a str, &'a str, &'a str, &'a str);
type Window<'a> = (&'a str, DateTime<Utc>);

fn field<'a>(row: &'a Value, key: &str) -> Result<&'a str> {
    row[key]
        .as_str()
        .with_context(|| format!("missing {key} in window input"))
}

fn contributions(edges: &[Value]) -> Result<BTreeMap<Attempt<'_>, (Window<'_>, bool)>> {
    let mut result = BTreeMap::new();
    for edge in edges {
        if edge["kind"] != "attempt_of" || edge["end_time"].is_null() {
            continue;
        }
        let end: DateTime<Utc> = field(edge, "end_time")?.parse()?;
        let start = end.timestamp().div_euclid(300) * 300;
        let window =
            DateTime::from_timestamp(start, 0).context("window outside timestamp range")?;
        let project = field(edge, "project_id")?;
        let key = (
            project,
            field(edge, "source_ns")?,
            field(edge, "trace_id")?,
            field(edge, "run_id")?,
            field(edge, "from_id")?,
        );
        let failed = matches!(field(edge, "status")?, "error" | "timeout");
        result.insert(key, ((project, window), failed));
    }
    Ok(result)
}

/// None means the previous aggregate version can be reused verbatim.
pub fn update(
    previous_edges: &[Value],
    edges: &[Value],
    previous_rows: &[Value],
) -> Result<Option<Vec<Value>>> {
    let old = contributions(previous_edges)?;
    let current = contributions(edges)?;
    let mut dirty = BTreeSet::new();
    for (key, (window, failed)) in &old {
        if current.get(key) != Some(&(*window, *failed)) {
            dirty.insert(*window);
        }
    }
    for (key, (window, failed)) in &current {
        if old.get(key) != Some(&(*window, *failed)) {
            dirty.insert(*window);
        }
    }
    if dirty.is_empty() {
        return Ok(None);
    }

    let mut rows = Vec::new();
    for row in previous_rows {
        let key = (
            field(row, "project_id")?,
            field(row, "window_start")?.parse()?,
        );
        if !dirty.contains(&key) {
            rows.push(row.clone());
        }
    }
    let mut counts = BTreeMap::<_, i64>::new();
    for (window, failed) in current.values() {
        if dirty.contains(window) {
            *counts.entry(*window).or_default() += i64::from(*failed);
        }
    }
    for ((project, start), count) in counts {
        rows.push(json!({"project_id":project, "window_start":start, "error_count":count}));
    }
    Ok(Some(rows))
}
