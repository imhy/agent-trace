//! Retain admitted membership and feedback revisions at their journal positions.
use anyhow::{Result, ensure};
use arrow_schema::{DataType::*, Field, Schema};
use serde_json::{Value, json};
use std::sync::Arc;
use trajectory_journal::RegisteredBatch;

pub(super) fn schema() -> Arc<Schema> {
    let required = [
        "project_id",
        "dataset_id",
        "example_id",
        "kind",
        "identity_key",
        "batch_token",
        "evidence_ref",
        "incarnation",
    ];
    let optional = [
        "experiment_id",
        "source_ns",
        "trace_id",
        "run_id",
        "feedback_key",
        "feedback_id",
    ];
    let mut fields: Vec<_> = required
        .iter()
        .map(|&name| Field::new(name, Utf8, false))
        .collect();
    fields.extend(optional.iter().map(|&name| Field::new(name, Utf8, true)));
    fields.extend(
        ["revision", "partition", "batch_seq", "ordinal"]
            .map(|name| Field::new(name, Int64, false)),
    );
    fields.extend([
        Field::new("score", Float64, true),
        Field::new("removed", Boolean, false),
    ]);
    Arc::new(Schema::new(fields))
}

pub(super) fn decode(project: &str, batches: Vec<RegisteredBatch>) -> Result<Vec<Value>> {
    let mut rows = Vec::new();
    for admitted in batches {
        let batch = trajectory_model::experiment::parse(&admitted.body)?;
        let receipt = admitted.receipt;
        ensure!(
            batch.observations.len() == receipt.event_count as usize
                && batch.batch_token == admitted.token
                && batch.partition == receipt.partition,
            "experiment receipt mismatch"
        );
        for (ordinal, observation) in batch.observations.into_iter().enumerate() {
            let identity = observation.identity()?;
            let mut row = serde_json::to_value(observation)?;
            row["identity_key"] = json!(identity);
            row["project_id"] = json!(project);
            row["batch_token"] = json!(admitted.token);
            row["evidence_ref"] = json!(admitted.evidence_ref);
            row["incarnation"] = json!(receipt.incarnation);
            row["partition"] = json!(receipt.partition);
            row["batch_seq"] = json!(receipt.batch_seq);
            row["ordinal"] = json!(ordinal);
            rows.push(row);
        }
    }
    Ok(rows)
}
