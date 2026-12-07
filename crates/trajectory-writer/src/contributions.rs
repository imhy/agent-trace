//! Additive run contributions retain their dimensions and revision for scoped reaggregation.
use super::{read_rows, seal};
use anyhow::{Context, Result};
use arrow_schema::{DataType, Field, Schema};
use chrono::{DateTime, Utc};
use serde_json::{Value, json};
use std::sync::Arc;
use trajectory_catalog::Tables;
use trajectory_model::{CONTRIBUTIONS, Storage};

pub const FIELDS: &[&str] = &[
    "project_id",
    "source_ns",
    "trace_id",
    "run_id",
    "parent_run_id",
    "start_time",
    "end_time",
    "status",
    "revision",
    "thread_id",
    "turn_id",
    "user_id",
    "cost_units",
    "cost_currency",
    "cost_scale",
    "total_tokens",
];

pub(super) fn schema() -> Arc<Schema> {
    let runs = super::schema("runs");
    let mut fields: Vec<_> = FIELDS
        .iter()
        .map(|name| runs.field_with_name(name).unwrap().clone())
        .collect();
    fields.extend(
        ["window_epoch_s", "duration_ns"].map(|name| Field::new(name, DataType::Int64, true)),
    );
    Arc::new(Schema::new(fields))
}

pub fn rows(runs: &[Value]) -> Result<Vec<Value>> {
    runs.iter()
        .map(|run| {
            let mut row = Value::Object(
                FIELDS
                    .iter()
                    .filter(|k| !run[**k].is_null())
                    .map(|k| (k.to_string(), run[*k].clone()))
                    .collect(),
            );
            let instant = |k: &str| -> Result<Option<DateTime<Utc>>> {
                run[k]
                    .as_str()
                    .map(|s| s.parse().context("invalid contribution time"))
                    .transpose()
            };
            if let Some(start) = instant("start_time")? {
                row["window_epoch_s"] = json!(start.timestamp().div_euclid(300) * 300);
                if let Some(end) = instant("end_time")?
                    && end >= start
                {
                    row["duration_ns"] = json!((end - start).num_nanoseconds());
                }
            }
            Ok(row)
        })
        .collect()
}

pub(super) async fn bootstrap(storage: &Storage, root: &str, manifest: &mut Tables) -> Result<()> {
    let runs = read_rows(storage, &manifest["runs"], FIELDS, None).await?;
    let uri = format!("s3://{}/{root}/{CONTRIBUTIONS}.lance", storage.bucket);
    let table = seal(storage, &uri, CONTRIBUTIONS, None, None, rows(&runs)?).await?;
    manifest.insert(CONTRIBUTIONS.to_owned(), table);
    Ok(())
}
