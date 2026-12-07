use crate::open;
use anyhow::Result;
use futures::future::try_join_all;
use lance::dataset::optimize::{CompactionOptions, compact_files, plan_compaction};
use trajectory_catalog::{TableVersion, Tables};
use trajectory_model::Storage;

/// Compact only the versions named by the release. Normal Lance compaction
/// makes mainline commits, so give it a private staging URI for this intent.
/// A lost writer can never change the table used by another publisher.
pub(crate) async fn compact_tables(
    storage: &Storage,
    root: &str,
    tables: &Tables,
) -> Result<Tables> {
    let versions = try_join_all(tables.iter().map(|(name, table)| async move {
        let mut pinned = open(storage, table).await?;
        let options = CompactionOptions::default();
        if plan_compaction(&pinned, &options).await?.num_tasks() == 0 {
            return Ok::<_, anyhow::Error>((name.clone(), table.clone()));
        }
        let uri = format!("s3://{}/{root}/{name}.lance", storage.bucket);
        // A Lance 14 shallow clone inherits its source version number.
        // Promote a detached snapshot to a normal manifest before cloning,
        // so Lance can reserve fragment IDs and commit the rewrite. This
        // creates a physical version only; consumers bind the catalog pin.
        if pinned.latest_version_id().await? != table.version {
            pinned.restore().await?;
        }
        let version = pinned.version_id();
        let mut staged = pinned.shallow_clone(&uri, version, None).await?;
        compact_files(&mut staged, options, None).await?;
        Ok((
            name.clone(),
            TableVersion {
                uri,
                version: staged.version_id(),
            },
        ))
    }))
    .await?;
    Ok(versions.into_iter().collect())
}
