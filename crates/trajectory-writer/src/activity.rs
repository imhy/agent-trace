//! Five-minute completed-root summaries. Each source trace owns its partial
//! buckets, so a correction can replace them using only the touched traces.
use super::{read_rows, seal};
use anyhow::{Context, Result};
use arrow_schema::{DataType, Field, Schema, TimeUnit};
use chrono::{DateTime, Utc};
use serde_json::{Value, json};
use std::{
    collections::{BTreeMap, BTreeSet},
    sync::Arc,
};
use trajectory_catalog::Tables;
use trajectory_model::{ACTIVITY, Storage};

pub(super) fn schema() -> Arc<Schema> {
    use DataType::{Int64, List, Struct, UInt64, Utf8};
    let costs = Struct(
        [
            Field::new("currency", Utf8, false),
            Field::new("scale", UInt64, false),
            Field::new("units", Utf8, false),
        ]
        .into_iter()
        .collect(),
    );
    Arc::new(Schema::new(vec![
        Field::new("project_id", Utf8, false),
        Field::new("source_ns", Utf8, false),
        Field::new("trace_id", Utf8, false),
        Field::new("user_id", Utf8, false),
        Field::new("window_epoch_s", Int64, false),
        Field::new(
            "latest_completion",
            DataType::Timestamp(TimeUnit::Nanosecond, Some("UTC".into())),
            false,
        ),
        Field::new("run_count", UInt64, false),
        Field::new("errors", UInt64, false),
        Field::new(
            "latencies_ns",
            List(Arc::new(Field::new("item", Int64, false))),
            false,
        ),
        Field::new("tokens", Utf8, false),
        Field::new("token_samples", UInt64, false),
        Field::new(
            "amounts",
            List(Arc::new(Field::new("item", costs, false))),
            false,
        ),
        Field::new("cost_samples", UInt64, false),
    ]))
}

#[derive(Default)]
struct Bucket {
    count: usize,
    errors: usize,
    latest: Option<DateTime<Utc>>,
    latencies: Vec<i64>,
    tokens: u128,
    token_samples: usize,
    costs: BTreeMap<(String, u64), i128>,
    cost_samples: usize,
}

fn eligible(row: &Value) -> bool {
    row["parent_run_id"].is_null() && row["user_id"].is_string() && row["end_time"].is_string()
}

pub(super) fn retractions(prior: &[Value]) -> Option<datafusion::prelude::Expr> {
    use datafusion::prelude::{col, lit};
    let traces: BTreeSet<_> = prior
        .iter()
        .filter(|row| eligible(row))
        .filter_map(|row| row["trace_id"].as_str())
        .collect();
    (!traces.is_empty())
        .then(|| col("trace_id").in_list(traces.into_iter().map(lit).collect(), false))
}

pub(super) fn rows(runs: &[Value]) -> Result<Vec<Value>> {
    let mut groups = BTreeMap::new();
    for row in runs.iter().filter(|row| eligible(row)) {
        let user = row["user_id"].as_str().context("missing activity user")?;
        let end = row["end_time"]
            .as_str()
            .context("missing completion time")?;
        let end: DateTime<Utc> = end.parse()?;
        let window = end.timestamp().div_euclid(300) * 300;
        let key = (
            row["project_id"].as_str().context("missing project")?,
            row["source_ns"].as_str().context("missing source")?,
            row["trace_id"].as_str().context("missing trace")?,
            user,
            window,
        );
        let group: &mut Bucket = groups.entry(key).or_default();
        group.count += 1;
        group.errors += usize::from(matches!(row["status"].as_str(), Some("error" | "timeout")));
        group.latest = group.latest.max(Some(end));
        if let Some(start) = row["start_time"].as_str() {
            let start: DateTime<Utc> = start.parse()?;
            if end >= start
                && let Some(ns) = (end - start).num_nanoseconds()
            {
                group.latencies.push(ns);
            }
        }
        if let Some(n) = row["total_tokens"].as_u64() {
            group.tokens += u128::from(n);
            group.token_samples += 1;
        }
        if let (Some(n), Some(scale), Some(currency)) = (
            row["cost_units"].as_i64(),
            row["cost_scale"].as_u64(),
            row["cost_currency"].as_str(),
        ) {
            *group.costs.entry((currency.to_owned(), scale)).or_default() += i128::from(n);
            group.cost_samples += 1;
        }
    }
    let mut rows = Vec::with_capacity(groups.len());
    for ((project, source, trace, user, window), mut bucket) in groups {
        bucket.latencies.sort_unstable();
        let amounts: Vec<_> = bucket.costs.into_iter().map(|((currency, scale), units)| {
            json!({"currency": currency, "scale": scale, "units": units.to_string()})
        }).collect();
        rows.push(json!({
            "project_id": project, "source_ns": source, "trace_id": trace, "user_id": user,
            "window_epoch_s": window, "latest_completion": bucket.latest,
            "run_count": bucket.count, "errors": bucket.errors, "latencies_ns": bucket.latencies,
            "tokens": bucket.tokens.to_string(), "token_samples": bucket.token_samples,
            "amounts": amounts, "cost_samples": bucket.cost_samples
        }));
    }
    Ok(rows)
}

pub(super) async fn bootstrap(storage: &Storage, root: &str, manifest: &mut Tables) -> Result<()> {
    if !manifest.contains_key(ACTIVITY) {
        let runs = read_rows(
            storage,
            &manifest["runs"],
            super::contributions::FIELDS,
            Some(
                datafusion::prelude::col("user_id")
                    .is_not_null()
                    .and(datafusion::prelude::col("parent_run_id").is_null()),
            ),
        )
        .await?;
        let uri = format!("s3://{}/{root}/{ACTIVITY}.lance", storage.bucket);
        manifest.insert(
            ACTIVITY.into(),
            seal(storage, &uri, ACTIVITY, None, None, rows(&runs)?).await?,
        );
    }
    Ok(())
}
