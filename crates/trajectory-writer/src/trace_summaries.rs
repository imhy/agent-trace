//! One row per source trace at the release containing its winning run headers.
use super::{contributions, read_rows, seal};
use anyhow::{Context, Result};
use arrow_schema::{DataType, Field, Schema, TimeUnit};
use chrono::{DateTime, Utc};
use serde_json::{Value, json};
use std::{collections::BTreeMap, sync::Arc};
use trajectory_catalog::Tables;
use trajectory_model::{Storage, TRACE_SUMMARIES};

pub(super) fn schema() -> Arc<Schema> {
    use DataType::{Int64, Utf8};
    let time = DataType::Timestamp(TimeUnit::Nanosecond, Some("UTC".into()));
    let mut fields = vec![
        Field::new("project_id", Utf8, false),
        Field::new("source_ns", Utf8, false),
        Field::new("trace_id", Utf8, false),
        Field::new("start_time", time, true),
        Field::new("duration_ns", Int64, true),
        Field::new("status", Utf8, false),
        Field::new("thread_id", Utf8, true),
        Field::new("user_id", Utf8, true),
    ];
    fields.extend(contributions::Usage::fields());
    Arc::new(Schema::new(fields))
}

pub(super) fn rows(runs: &[Value]) -> Result<Vec<Value>> {
    let mut groups = BTreeMap::new();
    for run in runs {
        let key = (
            run["project_id"].as_str().context("missing project")?,
            run["source_ns"].as_str().context("missing source")?,
            run["trace_id"].as_str().context("missing trace")?,
        );
        groups.entry(key).or_insert_with(Vec::new).push(run);
    }
    let mut rows = Vec::with_capacity(groups.len());
    for ((project, source, trace), group) in groups {
        let (mut row, _) = group_summary(&group)?;
        row["project_id"] = json!(project);
        row["source_ns"] = json!(source);
        row["trace_id"] = json!(trace);
        rows.push(row);
    }
    Ok(rows)
}

/// The caller supplies every winning run in one declared trace or turn.
pub(super) fn group_summary(group: &[&Value]) -> Result<(Value, usize)> {
    let mut start: Option<DateTime<Utc>> = None;
    let mut end: Option<DateTime<Utc>> = None;
    let mut complete = true;
    let mut errors = 0_usize;
    let mut usage = contributions::Usage::default();
    for run in group {
        if let Some(text) = run["start_time"].as_str() {
            let t = text.parse()?;
            start = Some(start.map_or(t, |old| old.min(t)));
        }
        if let Some(text) = run["end_time"].as_str() {
            end = end.max(Some(text.parse()?));
        } else {
            complete = false;
        }
        errors += usize::from(matches!(run["status"].as_str(), Some("error" | "timeout")));
        usage.add(run);
    }
    let status = if group.len() == 1 {
        group[0]["status"].as_str().context("missing run status")?
    } else if errors > 0 {
        "error"
    } else if complete {
        "ok"
    } else {
        "open"
    };
    let duration = start
        .zip(end)
        .filter(|(lo, hi)| complete && hi >= lo)
        .and_then(|(lo, hi)| (hi - lo).num_nanoseconds());
    let shared = |name: &str| {
        let value = &group[0][name];
        group.iter().all(|r| r[name] == *value).then_some(value)
    };
    let mut row = json!({
        "start_time": start,
        "duration_ns": duration, "status": status, "thread_id": shared("thread_id"), "user_id": shared("user_id")
    });
    usage.write(&mut row);
    Ok((row, errors))
}

pub(super) async fn bootstrap(storage: &Storage, root: &str, manifest: &mut Tables) -> Result<()> {
    if !manifest.contains_key(TRACE_SUMMARIES) {
        let runs = read_rows(storage, &manifest["runs"], contributions::FIELDS, None).await?;
        let uri = format!("s3://{}/{root}/{TRACE_SUMMARIES}.lance", storage.bucket);
        manifest.insert(
            TRACE_SUMMARIES.into(),
            seal(storage, &uri, TRACE_SUMMARIES, None, None, rows(&runs)?).await?,
        );
    }
    Ok(())
}
