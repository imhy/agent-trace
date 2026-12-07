//! Materialize complete turns across source traces from the staged contribution cut.
use super::{contributions, read_rows, seal, trace_summaries};
use anyhow::{Context, Result};
use arrow_schema::{DataType, Field, Schema, TimeUnit};
use datafusion::prelude::{col, lit};
use serde_json::{Value, json};
use std::{
    collections::{BTreeMap, BTreeSet},
    sync::Arc,
};
use trajectory_catalog::{TableVersion, Tables};
use trajectory_model::{CONTRIBUTIONS, Storage, TURN_SUMMARIES};

pub(super) fn schema() -> Arc<Schema> {
    use DataType::{Int64, List, UInt64, Utf8};
    let strings = List(Arc::new(Field::new("item", Utf8, false)));
    let mut fields = vec![
        Field::new("project_id", Utf8, false),
        Field::new("thread_id", Utf8, false),
        Field::new("source_ns", Utf8, false),
        Field::new("turn_id", Utf8, false),
        Field::new(
            "start_time",
            DataType::Timestamp(TimeUnit::Nanosecond, Some("UTC".into())),
            true,
        ),
        Field::new("duration_ns", Int64, true),
        Field::new("status", Utf8, false),
        Field::new("user_id", Utf8, true),
        Field::new("run_count", UInt64, false),
        Field::new("errors", UInt64, false),
        Field::new("member_statuses", strings.clone(), false),
        Field::new("root_statuses", strings, false),
    ];
    fields.extend(contributions::Usage::fields());
    Arc::new(Schema::new(fields))
}

fn rows(runs: &[Value]) -> Result<Vec<Value>> {
    let mut groups = BTreeMap::new();
    for run in runs {
        let key = (
            run["project_id"].as_str().context("missing project")?,
            run["thread_id"].as_str().context("missing thread")?,
            run["source_ns"].as_str().context("missing source")?,
            run["turn_id"]
                .as_str()
                .or_else(|| run["trace_id"].as_str())
                .context("missing turn")?,
        );
        groups.entry(key).or_insert_with(Vec::new).push(run);
    }
    let mut rows = Vec::with_capacity(groups.len());
    for ((project, thread, source, turn), group) in groups {
        let (mut row, errors) = trace_summaries::group_summary(&group)?;
        let mut statuses = BTreeSet::new();
        let mut roots = BTreeSet::new();
        for member in &group {
            let status = member["status"].as_str().context("missing run status")?;
            statuses.insert(status);
            if member["parent_run_id"].is_null() {
                roots.insert(status);
            }
        }
        row["project_id"] = json!(project);
        row["thread_id"] = json!(thread);
        row["source_ns"] = json!(source);
        row["turn_id"] = json!(turn);
        row["run_count"] = json!(group.len());
        row["errors"] = json!(errors);
        row["member_statuses"] = json!(statuses);
        row["root_statuses"] = json!(roots);
        rows.push(row);
    }
    Ok(rows)
}

pub(super) async fn stage(
    storage: &Storage,
    root: &str,
    previous: Option<&TableVersion>,
    touched: &BTreeSet<String>,
    manifest: &mut Tables,
) -> Result<()> {
    if let Some(table) = previous
        && touched.is_empty()
    {
        manifest.insert(TURN_SUMMARIES.into(), table.clone());
        return Ok(());
    }
    let filter = previous
        .map(|_| col("thread_id").in_list(touched.iter().cloned().map(lit).collect(), false));
    let runs = read_rows(
        storage,
        &manifest[CONTRIBUTIONS],
        contributions::FIELDS,
        Some(
            filter
                .clone()
                .unwrap_or_else(|| col("thread_id").is_not_null()),
        ),
    )
    .await?;
    let uri = format!("s3://{}/{root}/{TURN_SUMMARIES}.lance", storage.bucket);
    manifest.insert(
        TURN_SUMMARIES.into(),
        seal(
            storage,
            &uri,
            TURN_SUMMARIES,
            previous,
            filter,
            rows(&runs)?,
        )
        .await?,
    );
    Ok(())
}
