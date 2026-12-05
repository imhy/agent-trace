//! Emit a historical latency table in an isolated test namespace for the public recovery trial.
use anyhow::{Result, ensure};
use arrow_array::{RecordBatch, RecordBatchIterator};
use lance::{Dataset, dataset::WriteParams};
use lance_io::object_store::{ObjectStoreParams, StorageOptionsAccessor};
use serde_json::json;
use std::sync::Arc;
use trajectory_model::Storage;

#[tokio::main]
async fn main() -> Result<()> {
    let args: Vec<_> = std::env::args().skip(1).collect();
    ensure!(args.len() == 2, "expected fixture directory and mode");
    ensure!(
        args[0].starts_with("mvp_")
            && args[0]
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || b == b'_'),
        "invalid fixture directory"
    );
    let storage = Storage::from_env();
    let schema = trajectory_writer::latency::schema();
    let mut decoder = arrow_json::ReaderBuilder::new(schema.clone()).build_decoder()?;
    match args[1].as_str() {
        "incompatible" => decoder.serialize(&[json!({"project_id":"red","window_epoch_s":1767225900i64,"mapping":"old/buckets/ms","buckets":"{\"9\":1}","sample_count":1,"p50_ns":9.0,"p95_ns":9.0,"p99_ns":9.0})])?,
        "expired" => (),
        _=>anyhow::bail!("unknown fixture mode"),
    }
    let batch = decoder
        .flush()?
        .unwrap_or_else(|| RecordBatch::new_empty(schema.clone()));
    let uri = format!(
        "s3://{}/test-fixtures/{}/{}.lance",
        storage.bucket, args[0], args[1]
    );
    let params = WriteParams {
        store_params: Some(ObjectStoreParams {
            storage_options_accessor: Some(Arc::new(StorageOptionsAccessor::with_static_options(
                storage.options(),
            ))),
            ..Default::default()
        }),
        ..Default::default()
    };
    let ds = Dataset::write(
        RecordBatchIterator::new(vec![Ok(batch)], schema),
        &uri,
        Some(params),
    )
    .await?;
    println!("{}", json!({"uri":uri,"version":ds.version_id()}));
    Ok(())
}
