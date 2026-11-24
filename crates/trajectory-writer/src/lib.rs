//! Materialize a complete, immutable snapshot for a claimed batch cut.
mod projection;
use anyhow::Result;
use arrow_array::{RecordBatch, RecordBatchIterator};
use arrow_schema::{DataType, Field, Schema, TimeUnit};
use lance::{Dataset, dataset::WriteParams};
use lance_io::object_store::{ObjectStoreParams, StorageOptionsAccessor};
use serde_json::Value;
use std::sync::Arc;
use trajectory_catalog::{Catalog, TableVersion, Tables};
use trajectory_journal::Journal;
use trajectory_model::{Storage, TABLES};

fn schema(name: &str) -> Arc<Schema> {
    use DataType::{Int64, Utf8};
    let time = DataType::Timestamp(TimeUnit::Nanosecond, Some("UTC".into()));
    let mut fields = vec![
        Field::new("project_id", Utf8, false),
        Field::new("source_ns", Utf8, false),
        Field::new("trace_id", Utf8, false),
    ];
    let cols = match name {
        "raw_receipts" => vec![
            ("event_id", Utf8, false),
            ("protocol", Utf8, false),
            ("batch_token", Utf8, false),
            ("evidence_ref", Utf8, false),
        ],
        "events" => vec![
            ("event_id", Utf8, false),
            ("run_id", Utf8, false),
            ("attempt_id", Utf8, true),
            ("parent_run_id", Utf8, true),
            ("retry_of", Utf8, true),
            ("kind", Utf8, false),
            ("status", Utf8, true),
            ("revision", Int64, false),
            ("event_time", time, false),
        ],
        "runs" => vec![
            ("run_id", Utf8, false),
            ("parent_run_id", Utf8, true),
            ("status", Utf8, false),
            ("start_time", time.clone(), true),
            ("end_time", time, true),
            ("failed_attempts", Int64, false),
        ],
        "trace_edges" => vec![
            ("run_id", Utf8, false),
            ("kind", Utf8, false),
            ("from_id", Utf8, false),
            ("to_id", Utf8, false),
            ("start_time", time.clone(), true),
            ("end_time", time, true),
            ("status", Utf8, true),
            ("retry_of", Utf8, true),
        ],
        _ => unreachable!(),
    };
    fields.extend(
        cols.into_iter()
            .map(|(n, t, nullable)| Field::new(n, t, nullable)),
    );
    if matches!(name, "events" | "raw_receipts") {
        fields.extend([
            Field::new("incarnation", Utf8, false),
            Field::new("partition", Int64, false),
            Field::new("batch_seq", Int64, false),
            Field::new("ordinal", Int64, false),
        ]);
    }
    Arc::new(Schema::new(fields))
}

async fn seal(storage: &Storage, uri: &str, name: &str, rows: Vec<Value>) -> Result<TableVersion> {
    let schema = schema(name);
    let mut decoder = arrow_json::ReaderBuilder::new(schema.clone()).build_decoder()?;
    let mut batches = Vec::new();
    for part in rows.chunks(1024) {
        decoder.serialize(part)?;
        if let Some(batch) = decoder.flush()? {
            batches.push(Ok(batch));
        }
    }
    if batches.is_empty() {
        batches.push(Ok(RecordBatch::new_empty(schema.clone())));
    }
    let reader = RecordBatchIterator::new(batches, schema);
    let params = WriteParams {
        store_params: Some(ObjectStoreParams {
            storage_options_accessor: Some(Arc::new(StorageOptionsAccessor::with_static_options(
                storage.options(),
            ))),
            ..Default::default()
        }),
        ..Default::default()
    };
    let dataset = Dataset::write(reader, uri, Some(params)).await?;
    Ok(TableVersion {
        uri: uri.into(),
        version: dataset.version_id(),
    })
}

pub async fn project_once(
    catalog: &Catalog,
    journal: &dyn Journal,
    storage: &Storage,
) -> Result<Option<i64>> {
    let Some(claim) = catalog.claim().await? else {
        return Ok(None);
    };
    // Stage B rebuilds from the accepted prefix. The cut excludes concurrent appends.
    let mut batches = Vec::new();
    for (partition, end) in claim.cut.iter().enumerate() {
        batches.extend(journal.read_range(partition as i16, 1..*end).await?);
    }
    let mut tables = Tables::new();
    for (name, rows) in TABLES.into_iter().zip(projection::project(batches)?) {
        let uri = format!("s3://{}/releases/{}/{name}.lance", storage.bucket, claim.id);
        tables.insert(name.to_owned(), seal(storage, &uri, name, rows).await?);
    }
    Ok(Some(catalog.publish(&claim, &tables).await?))
}
