use lance::dataset::mem_wal::{ShardWriter, WalTailer};

// Compiling this example checks both public MemWAL types and Arrow type compatibility.
fn main() {
    let _: Option<(ShardWriter, WalTailer)> = None;
    let _: Option<arrow_array::RecordBatch> = None::<datafusion::arrow::record_batch::RecordBatch>;
}
