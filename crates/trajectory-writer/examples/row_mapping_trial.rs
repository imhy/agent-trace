//! Inspect pinned Lance row addresses for the Q01/Q03 remapping trial and E26 file inventory.
use anyhow::{Result, ensure};
use datafusion::prelude::{col, lit};
use lance::dataset::builder::DatasetBuilder;
use serde_json::json;
use std::io;
use trajectory_catalog::TableVersion;
use trajectory_model::Storage;

#[tokio::main]
async fn main() -> Result<()> {
    let args: Vec<_> = std::env::args().skip(1).collect();
    let inventory = args == ["--inventory"];
    ensure!(
        args.is_empty() || inventory,
        "usage: row_mapping_trial [--inventory]"
    );
    let pins: Vec<TableVersion> = serde_json::from_reader(io::stdin().lock())?;
    let mut snapshots = Vec::new();
    for pin in pins {
        let ds = DatasetBuilder::from_uri(&pin.uri)
            .with_storage_options(Storage::from_env().options())
            .with_version(pin.version)
            .load()
            .await?;
        let mut scan = ds.scan();
        if inventory {
            scan.project(&["run_id", "start_time"])?;
        } else {
            scan.project(&["source_ns", "trace_id", "run_id", "status", "revision"])?
                .filter_expr(
                    col("source_ns")
                        .eq(lit("native"))
                        .and(col("run_id").eq(lit("tie"))),
                );
        }
        scan.with_row_address();
        let rows = scan.try_into_batch().await?;
        let mut writer = arrow_json::ArrayWriter::new(Vec::new());
        writer.write(&rows)?;
        writer.finish()?;
        let rows: Vec<serde_json::Value> = serde_json::from_slice(&writer.into_inner())?;
        let fragments: Vec<_> = ds
            .fragments()
            .iter()
            .map(|f| {
                let mut info = json!({"id": f.id, "deletion_file": f.deletion_file.is_some()});
                if inventory {
                    info["files"] =
                        json!(f.files.iter().map(|file| &file.path).collect::<Vec<_>>());
                }
                info
            })
            .collect();
        snapshots.push(json!({"pin":pin,"fragments":fragments,"rows":rows}));
    }
    println!("{}", serde_json::to_string(&snapshots)?);
    Ok(())
}
