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
use std::{collections::BTreeSet, sync::Arc};

/// Consolidate eight similarly sized segments at a time. The weights come
/// from Lance's fragment coverage in the release being extended.
fn merge_group(weights: &[u64], mut incoming: u64) -> Vec<usize> {
    const FANOUT: u64 = 8;
    let mut selected = Vec::new();
    while incoming > 0 {
        let level = incoming.ilog(FANOUT);
        let peers: Vec<_> = weights
            .iter()
            .enumerate()
            .filter(|(_, w)| **w > 0 && w.ilog(FANOUT) == level)
            .take(FANOUT as usize - 1)
            .collect();
        if peers.len() < FANOUT as usize - 1 {
            break;
        }
        for (index, weight) in peers {
            selected.push(index);
            incoming += weight;
        }
    }
    selected
}

/// Publish new coverage and consolidate similarly sized B-tree segments in the
/// same detached transaction. Earlier releases keep their original segments.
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
        if unknown {
            removals.extend(prior.iter().copied().cloned());
        } else {
            let weights: Vec<_> = prior
                .iter()
                .map(|i| i.fragment_bitmap.as_ref().unwrap().len())
                .collect();
            let selected = merge_group(&weights, uncovered.len() as u64);
            if !selected.is_empty() {
                let mut covered = BTreeSet::new();
                for pos in selected {
                    let old = prior[pos];
                    covered.extend(old.fragment_bitmap.as_ref().unwrap().iter());
                    removals.push(old.clone());
                }
                // A segment can retain addresses for fragments removed at this
                // cut. Only live fragments may enter the new Lance build.
                uncovered.extend(
                    dataset
                        .fragments()
                        .iter()
                        .map(|f| f.id as u32)
                        .filter(|id| covered.contains(id)),
                );
            }
        }
        let mut params = ScalarIndexParams::default();
        if column == "replay_key" {
            // A trace page seeks only a few adjacent ranks. Bound the number
            // of unrelated ranks fetched with each Lance B-tree leaf.
            params = params.with_params(&serde_json::json!({"zone_size":512}));
        }
        let segment = dataset
            .create_index_builder(&[column], IndexType::BTree, &params)
            .name(name)
            .replace(true)
            .fragments(uncovered)
            .execute_uncommitted()
            .await?;
        additions.push(segment);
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

#[cfg(test)]
mod tests {
    use super::*;
    use arrow_array::{ArrayRef, RecordBatch, RecordBatchIterator, UInt32Array};
    use lance::dataset::{InsertBuilder, WriteMode, WriteParams};

    #[tokio::test]
    async fn bounded_segments_preserve_old_pins() -> Result<()> {
        let root = tempfile::tempdir()?;
        let batch = |id| {
            RecordBatch::try_from_iter([("id", Arc::new(UInt32Array::from(vec![id])) as ArrayRef)])
        };
        let first = batch(0)?;
        let schema = first.schema();
        let mut ds = Dataset::write(
            RecordBatchIterator::new([Ok(first)], schema),
            root.path().to_str().unwrap(),
            None,
        )
        .await?;
        ds = index_columns(ds, &["id"]).await?;
        let pinned = ds.clone();
        for id in 1..=64 {
            let parent = Arc::new(ds);
            let appended = InsertBuilder::new(parent.clone())
                .with_params(&WriteParams {
                    mode: WriteMode::Append,
                    ..Default::default()
                })
                .execute_uncommitted(vec![batch(id)?])
                .await?;
            ds = CommitBuilder::new(parent)
                .with_detached(true)
                .execute(appended)
                .await?;
            ds = index_columns(ds, &["id"]).await?;
            if id + 1 == 8 || id + 1 == 64 {
                assert_eq!(ds.load_indices().await?.len(), 1);
            }
        }
        assert_eq!(ds.load_indices().await?.len(), 2);
        for (dataset, expected) in [(&pinned, vec![0]), (&ds, vec![0, 7, 63, 64])] {
            let mut scan = dataset.scan();
            scan.filter("id IN (0,7,63,64)")?;
            let values = scan.try_into_batch().await?;
            let mut ids = values
                .column(0)
                .as_any()
                .downcast_ref::<UInt32Array>()
                .unwrap()
                .values()
                .to_vec();
            ids.sort_unstable();
            assert_eq!(ids, expected);
        }
        Ok(())
    }
}
