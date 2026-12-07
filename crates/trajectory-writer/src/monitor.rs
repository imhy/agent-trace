//! Publish immutable monitoring membership and evaluator outcomes before committing their catalog reference.
use anyhow::Result;
use arrow_schema::{DataType::*, Field, Schema};
use serde_json::Value;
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
