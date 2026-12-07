use crate::open;
use anyhow::Result;
use futures::future::try_join_all;
use lance::dataset::optimize::{CompactionOptions, compact_files, plan_compaction};
use trajectory_catalog::{Catalog, TableVersion, Tables};
use trajectory_model::Storage;

/// Compact only the versions named by the release. All public readers and
/// incremental writers use explicit pins. The catalog fences publication.
pub(crate) async fn compact_tables(
    catalog: &Catalog,
    storage: &Storage,
    tables: &Tables,
) -> Result<Tables> {
    let lock = catalog.lock_compaction().await?;
    let versions = try_join_all(tables.iter().map(|(name, table)| async move {
        let mut pinned = open(storage, table).await?;
        let options = CompactionOptions::default();
        if plan_compaction(&pinned, &options).await?.num_tasks() == 0 {
            return Ok::<_, anyhow::Error>((name.clone(), table.clone()));
        }
        // Lance 14 reserves fragment IDs on the mainline. Restore the
        // release's exact snapshot there before the index-aware rewrite.
        if pinned.latest_version_id().await? != table.version {
            pinned.restore().await?;
        }
        compact_files(&mut pinned, options, None).await?;
        Ok((
            name.clone(),
            TableVersion {
                uri: table.uri.clone(),
                version: pinned.version_id(),
            },
        ))
    }))
    .await?;
    lock.commit().await?;
    Ok(versions.into_iter().collect())
}
