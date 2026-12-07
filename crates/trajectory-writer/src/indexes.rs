use anyhow::Result;
use lance::{
    Dataset,
    dataset::{
        CommitBuilder,
        transaction::{Operation, Transaction},
    },
    index::DatasetIndexExt,
};
use lance_index::{IndexType, scalar::ScalarIndexParams};
use std::sync::Arc;

/// Stage new B-tree segments only for fragments outside the pinned index's
/// coverage. The dataset version published by the catalog includes the index
/// manifest. Other writers may stage different successors of the same version.
pub(crate) async fn index_columns(mut dataset: Dataset, columns: &[&str]) -> Result<Dataset> {
    let current = dataset.load_indices().await?;
    let mut additions = Vec::new();
    let mut removals = Vec::new();
    for &column in columns {
        let name = format!("{column}_btree");
        let prior: Vec<_> = current.iter().filter(|index| index.name == name).collect();
        let unknown = prior.iter().any(|index| index.fragment_bitmap.is_none());
        let mut uncovered = Vec::new();
        for fragment in dataset.fragments().iter() {
            let id = u32::try_from(fragment.id)?;
            if unknown
                || !prior.iter().any(|index| {
                    index
                        .fragment_bitmap
                        .as_ref()
                        .is_some_and(|ids| ids.contains(id))
                })
            {
                uncovered.push(id);
            }
        }
        if uncovered.is_empty() {
            continue;
        }
        let params = ScalarIndexParams::default();
        let segment = dataset
            .create_index_builder(&[column], IndexType::BTree, &params)
            .name(name)
            .replace(true)
            .fragments(uncovered)
            .execute_uncommitted()
            .await?;
        additions.push(segment);
        if unknown {
            removals.extend(prior.into_iter().cloned());
        }
    }
    if additions.is_empty() {
        return Ok(dataset);
    }
    let txn = Transaction::new(
        dataset.version_id(),
        Operation::CreateIndex {
            new_indices: additions,
            removed_indices: removals,
        },
        None,
    );
    Ok(CommitBuilder::new(Arc::new(dataset))
        .with_detached(true)
        .execute(txn)
        .await?)
}
