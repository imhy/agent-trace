//! Inspect physical addresses on the same catalog pins used by the public Q01/Q03 trial.
use anyhow::Result;
use datafusion::prelude::{col, lit};
use lance::dataset::builder::DatasetBuilder;
use serde_json::json;
use std::io;
use trajectory_catalog::TableVersion;
use trajectory_model::Storage;

#[tokio::main]
async fn main() -> Result<()> {
    let pins: Vec<TableVersion> = serde_json::from_reader(io::stdin().lock())?;
    let mut snapshots = Vec::new();
    for pin in pins {
        let ds = DatasetBuilder::from_uri(&pin.uri)
            .with_storage_options(Storage::from_env().options())
            .with_version(pin.version)
            .load()
            .await?;
        let mut scan = ds.scan();
        scan.project(&["source_ns", "trace_id", "run_id", "status", "revision"])?
            .filter_expr(
                col("source_ns")
                    .eq(lit("native"))
                    .and(col("run_id").eq(lit("tie"))),
            )
            .with_row_address();
        let rows = scan.try_into_batch().await?;
        let mut writer = arrow_json::ArrayWriter::new(Vec::new());
        writer.write(&rows)?;
        writer.finish()?;
        let rows: Vec<serde_json::Value> = serde_json::from_slice(&writer.into_inner())?;
        let fragments: Vec<_> = ds
            .fragments()
            .iter()
            .map(|f| json!({"id":f.id, "deletion_file":f.deletion_file.is_some()}))
            .collect();
        snapshots.push(json!({"pin":pin,"fragments":fragments,"rows":rows}));
    }
    println!("{}", serde_json::to_string(&snapshots)?);
    Ok(())
}
