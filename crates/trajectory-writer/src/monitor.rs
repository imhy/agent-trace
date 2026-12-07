//! Publish immutable monitoring membership and evaluator outcomes before committing their catalog reference.
use anyhow::{Context, Result};
use arrow_schema::{DataType::*, Field, Schema};
use serde_json::{Value, json};
use std::sync::Arc;
use trajectory_catalog::TableVersion;
use trajectory_model::{Scope, Storage};

pub(super) const TABLE: &str = "monitor_output";
pub(super) fn schema() -> Arc<Schema> {
    let mut fields: Vec<_> = [
        "source_ns",
        "trace_id",
        "run_id",
        "evaluation_key",
        "feedback_key",
        "outcome",
    ]
    .into_iter()
    .map(|name| Field::new(name, Utf8, false))
    .collect();
    fields.extend([
        Field::new("score", Float64, true),
        Field::new("error", Utf8, true),
    ]);
    Arc::new(Schema::new(fields))
}
pub async fn stage(storage: &Storage, scope: &Scope, rows: Vec<Value>) -> Result<TableVersion> {
    // Competing attempts have independent staging paths. The fenced catalog insert chooses one pin.
    let root = scope.object(&format!("monitor/{}", uuid::Uuid::new_v4()));
    let uri = format!("s3://{}/{root}/output.lance", storage.bucket);
    super::seal(storage, &uri, TABLE, None, None, rows).await
}

pub(super) const EXPORTS: &str = "monitor_export_membership";

pub(super) fn export_schema() -> Arc<Schema> {
    Arc::new(Schema::new(vec![
        Field::new("subject_key", Utf8, false),
        Field::new("execution_key", Utf8, false),
        Field::new("release_id", Int64, false),
    ]))
}

/// Each catalog execution is appended once to the pinned project directory.
/// Detached Lance commits keep an abandoned append invisible to retries.
pub async fn append_members(
    storage: &Storage,
    scope: &Scope,
    previous: Option<&TableVersion>,
    execution: &str,
    release: i64,
    evaluations: &[Value],
) -> Result<TableVersion> {
    let members = evaluations
        .iter()
        .map(|row| {
            let field = |name: &str| row[name].as_str().context("incomplete export subject");
            let key = trajectory_model::experiment::subject_key(
                field("source_ns")?,
                field("trace_id")?,
                field("run_id")?,
            )?;
            Ok(json!({"subject_key":key,"execution_key":execution,"release_id":release}))
        })
        .collect::<Result<Vec<_>>>()?;
    let root = scope.object(&format!(
        "monitor/{}/membership.lance",
        uuid::Uuid::new_v4()
    ));
    super::seal(
        storage,
        &format!("s3://{}/{root}", storage.bucket),
        EXPORTS,
        previous,
        None,
        members,
    )
    .await
}
