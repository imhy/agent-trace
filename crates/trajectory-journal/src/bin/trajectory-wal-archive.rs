use anyhow::{Context, Result, ensure};
use trajectory_catalog::Catalog;
use trajectory_journal::SegmentJournal;
use trajectory_model::{Storage, database_url};
#[tokio::main]
async fn main() -> Result<()> {
    let args: Vec<_> = std::env::args().skip(1).collect();
    ensure!(
        args.len() == 2 || (args.len() == 3 && args[2] == "--collect"),
        "usage: trajectory-wal-archive PARTITION EXCLUSIVE_FLOOR [--collect]"
    );
    let catalog = Catalog::connect(&database_url()).await?;
    let journal = SegmentJournal::new(catalog, &Storage::from_env())?;
    println!(
        "{}",
        journal
            .archive_before(
                args[0].parse().context("partition")?,
                args[1].parse().context("floor")?,
                args.len() == 3
            )
            .await?
    );
    Ok(())
}
