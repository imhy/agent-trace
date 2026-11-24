//! Materialize a complete, immutable snapshot for a claimed batch cut.
mod projection;
mod windows;
use anyhow::Result;
use arrow_array::{RecordBatch, RecordBatchIterator};
use arrow_schema::{DataType, Field, Schema, TimeUnit};
use lance::dataset::builder::DatasetBuilder;
use lance::{Dataset, dataset::WriteParams};
use lance_io::object_store::{ObjectStoreParams, StorageOptionsAccessor};
use serde_json::Value;
use std::{collections::BTreeMap, sync::Arc};
use trajectory_catalog::{Catalog, TableVersion, Tables};
use trajectory_journal::Journal;
use trajectory_model::{Storage, TOOL_ERRORS};

fn schema(name: &str) -> Arc<Schema> {
    use DataType::{Int64, Utf8};
    let time = DataType::Timestamp(TimeUnit::Nanosecond, Some("UTC".into()));
    if name == TOOL_ERRORS {
        return Arc::new(Schema::new(vec![
            Field::new("project_id", Utf8, false),
            Field::new("window_start", time, false),
            Field::new("error_count", Int64, false),
        ]));
    }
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
            ("revision", Int64, false),
            ("fact_digest", Utf8, false),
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

async fn read_rows(storage: &Storage, table: &TableVersion) -> Result<Vec<Value>> {
    let dataset = DatasetBuilder::from_uri(&table.uri)
        .with_version(table.version)
        .with_storage_options(storage.options())
        .load()
        .await?;
    let batch = dataset.scan().try_into_batch().await?;
    let mut writer = arrow_json::ArrayWriter::new(Vec::new());
    writer.write(&batch)?;
    writer.finish()?;
    Ok(serde_json::from_slice(&writer.into_inner())?)
}

fn run_key(row: &Value) -> (&str, &str, &str) {
    (
        row["source_ns"].as_str().unwrap(),
        row["trace_id"].as_str().unwrap(),
        row["run_id"].as_str().unwrap(),
    )
}

fn assign_revisions(runs: &mut [Value], previous: &[Value], release: i64) {
    let previous: BTreeMap<_, _> = previous.iter().map(|row| (run_key(row), row)).collect();
    for run in runs {
        let revision = previous
            .get(&run_key(run))
            .filter(|old| old["fact_digest"] == run["fact_digest"])
            .and_then(|old| old["revision"].as_i64())
            .unwrap_or(release);
        run["revision"] = Value::from(revision);
    }
}

pub async fn project_once(
    catalog: &Catalog,
    journal: &dyn Journal,
    storage: &Storage,
) -> Result<Option<i64>> {
    let Some(claim) = catalog.claim().await? else {
        return Ok(None);
    };
    // The claimed prefix excludes concurrent appends.
    let mut batches = Vec::new();
    for (partition, end) in claim.cut.iter().enumerate() {
        batches.extend(journal.read_range(partition as i16, 1..*end).await?);
    }
    let mut tables = Tables::new();
    let previous = if claim.predecessor > 0 {
        catalog.release(Some(claim.predecessor)).await?.tables
    } else {
        Tables::new()
    };
    let [raw, events, mut runs, edges] = projection::project(batches)?;
    let previous_runs = if let Some(table) = previous.get("runs") {
        read_rows(storage, table).await?
    } else {
        Vec::new()
    };
    assign_revisions(&mut runs, &previous_runs, claim.predecessor + 1);

    let mut output = Vec::new();
    if let Some(aggregate) = previous.get(TOOL_ERRORS) {
        let previous_edges = read_rows(storage, &previous["trace_edges"]).await?;
        let previous_windows = read_rows(storage, aggregate).await?;
        if let Some(updated) = windows::update(&previous_edges, &edges, &previous_windows)? {
            output.push((TOOL_ERRORS, updated));
        } else {
            tables.insert(TOOL_ERRORS.to_owned(), aggregate.clone());
        }
    } else {
        output.push((
            TOOL_ERRORS,
            windows::update(&[], &edges, &[])?.unwrap_or_default(),
        ));
    }
    output.extend([
        ("raw_receipts", raw),
        ("events", events),
        ("runs", runs),
        ("trace_edges", edges),
    ]);
    for (name, rows) in output {
        let uri = format!("s3://{}/releases/{}/{name}.lance", storage.bucket, claim.id);
        tables.insert(name.to_owned(), seal(storage, &uri, name, rows).await?);
    }
    trajectory_model::crash_checkpoint("after-staging");
    let release = catalog.publish(&claim, &tables).await?;
    trajectory_model::crash_checkpoint("after-publish");
    Ok(Some(release))
}
