//! Stage D step 12. Compare the coordinates returned to each caller with independent WAL replay.
use anyhow::{Context, Result, ensure};
use arrow_array::{RecordBatch, StringArray};
use datafusion::arrow::datatypes::{DataType, Field, Schema};
use lance::dataset::mem_wal::{ShardWriter, ShardWriterConfig, WalTailer, WriteResult};
use lance_io::object_store::{ObjectStore, ObjectStoreParams, StorageOptionsAccessor};
use std::{collections::BTreeMap, env, process::Command, sync::Arc, time::Duration};
use trajectory_model::Storage;
use uuid::Uuid;

fn batch(schema: &Arc<Schema>, id: &str) -> Result<Vec<RecordBatch>> {
    Ok(vec![RecordBatch::try_new(
        schema.clone(),
        vec![Arc::new(StringArray::from(vec![id]))],
    )?])
}

fn report(id: &str, epoch: u64, result: WriteResult, expected_start: usize) -> Result<()> {
    // Exhaustive destructuring makes a change to the pinned return contract visible at build time.
    let WriteResult { batch_positions } = result;
    println!("put {id} epoch {epoch} returned {batch_positions:?}");
    ensure!(
        batch_positions == (expected_start..expected_start + 1),
        "unexpected range for {id}"
    );
    Ok(())
}

struct Location {
    epoch: u64,
    entry: u64,
    slot: usize,
}

async fn check_replay(tailer: WalTailer, scenario: &str) -> Result<()> {
    let mut found = BTreeMap::new();
    let start = tailer.first_position().await?;
    let end = tailer.next_position().await?;
    for pos in start..end {
        let entry = tailer.read_entry(pos).await?.context("missing WAL entry")?;
        for (slot, batch) in entry.batches.iter().enumerate() {
            let ids = batch
                .column_by_name("request_id")
                .context("missing request ID")?
                .as_any()
                .downcast_ref::<StringArray>()
                .context("expected UTF-8 request ID")?;
            ensure!(batch.num_rows() == 1, "unexpected probe batch size");
            let id = ids.value(0);
            println!(
                "read {id} epoch {} WAL entry {pos} batch {slot}",
                entry.writer_epoch
            );
            ensure!(
                found
                    .insert(
                        id.to_owned(),
                        Location {
                            epoch: entry.writer_epoch,
                            entry: pos,
                            slot
                        }
                    )
                    .is_none(),
                "duplicate {id}"
            );
        }
    }
    ensure!(found.len() == 3, "expected three durable requests");
    let (a, b, c) = (
        found.get("A1").context("missing A1")?,
        found.get("A2").context("missing A2")?,
        found.get("B1").context("missing B1")?,
    );
    ensure!(
        a.epoch == b.epoch && b.epoch < c.epoch && b.entry < c.entry,
        "invalid writer epochs or replay order"
    );
    if scenario == "grouped" {
        ensure!(
            a.entry == b.entry && (a.slot, b.slot) == (0, 1),
            "puts did not share a WAL entry"
        );
    } else {
        ensure!(
            a.entry < b.entry && (a.slot, b.slot) == (0, 0),
            "sequential puts did not flush separately"
        );
    }
    Ok(())
}

async fn trial(action: &str, scenario: &str, shard: Uuid) -> Result<()> {
    ensure!(
        matches!(action, "write" | "reopen" | "read"),
        "unknown action {action}"
    );
    ensure!(
        matches!(scenario, "grouped" | "separate"),
        "unknown scenario {scenario}"
    );
    let storage = Storage::from_env();
    let uri = format!("s3://{}/stage-d/{shard}", storage.bucket);
    let params = ObjectStoreParams {
        storage_options_accessor: Some(Arc::new(StorageOptionsAccessor::with_static_options(
            storage.options(),
        ))),
        ..Default::default()
    };
    let (store, path) = ObjectStore::from_uri_and_params(Default::default(), &uri, &params).await?;
    if action == "read" {
        return check_replay(WalTailer::new(store, path, shard), scenario).await;
    }

    let schema = Arc::new(Schema::new(vec![Field::new(
        "request_id",
        DataType::Utf8,
        false,
    )]));
    let config = ShardWriterConfig::new(shard)
        .with_enable_memtable(false)
        .with_durable_write(true)
        .with_max_wal_flush_interval(Duration::from_millis(50));
    let writer = ShardWriter::open(store, path, uri, config, schema.clone(), vec![]).await?;
    if action == "write" {
        let first = writer.put(batch(&schema, "A1")?);
        let second = writer.put(batch(&schema, "A2")?);
        let (a, b) = if scenario == "grouped" {
            // Both puts enqueue on this thread before the WAL flush task can run.
            tokio::try_join!(biased; first, second)?
        } else {
            (first.await?, second.await?)
        };
        report("A1", writer.epoch(), a, 0)?;
        report("A2", writer.epoch(), b, 1)?;
    } else {
        let result = writer.put(batch(&schema, "B1")?).await?;
        report("B1", writer.epoch(), result, 0)?;
    }
    // Exit after durable put. An explicit close/flush would weaken the readback test.
    Ok(())
}

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<()> {
    let args: Vec<_> = env::args().skip(1).collect();
    if let [action, scenario, shard] = args.as_slice() {
        return tokio::time::timeout(
            Duration::from_secs(60),
            trial(action, scenario, shard.parse()?),
        )
        .await?;
    }
    ensure!(args.is_empty(), "usage: memwal_positions");
    for scenario in ["grouped", "separate"] {
        let shard = Uuid::new_v4().to_string();
        println!("{scenario} flushes, shard {shard}");
        for action in ["write", "reopen", "read"] {
            let status = Command::new(env::current_exe()?)
                .args([action, scenario, &shard])
                .status()?;
            ensure!(status.success(), "{scenario} {action} failed: {status}");
        }
    }
    Ok(())
}
