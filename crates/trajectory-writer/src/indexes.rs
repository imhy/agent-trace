use anyhow::{Context, Result, ensure};
use futures::{StreamExt, TryStreamExt, stream};
use lance::{
    Dataset,
    dataset::{
        CommitBuilder,
        transaction::{Operation, Transaction},
    },
    index::DatasetIndexExt,
};
use lance_index::{IndexType, scalar::ScalarIndexParams};
use serde_json::{Value, json};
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

const EVENT_INDEX: &str = "identity_key_btree";

pub(crate) fn tiered() -> Result<bool> {
    match trajectory_model::setting("TRAJECTORY_IDENTITY", "exact").as_str() {
        "exact" => Ok(false),
        "tiered" => Ok(true),
        mode => anyhow::bail!("unknown TRAJECTORY_IDENTITY setting {mode}"),
    }
}

async fn coverage(ds: &Dataset) -> Result<Value> {
    Ok(serde_json::from_str(
        &ds.index_statistics(EVENT_INDEX).await?,
    )?)
}

fn matches_filter(stats: &Value, sealed: bool) -> bool {
    stats["segments"].as_array().is_some_and(|segments| {
        !segments.is_empty()
            && segments.iter().all(|s| {
                s["membership_filter"] == "ribbon"
                    || (!sealed && s["membership_filter"] == "cuckoo")
            })
    })
}

/// A compacted event population uses sealed Ribbon filters. Its exact rows and
/// all historic cuts remain pinned even when no fragment needed a physical rewrite.
pub(crate) async fn seal_identities(ds: Dataset, force: bool) -> Result<Dataset> {
    if !tiered()? {
        return Ok(ds);
    }
    build(ds, &["identity_key"], true, force).await
}

pub(crate) async fn index_columns(ds: Dataset, columns: &[&str]) -> Result<Dataset> {
    build(ds, columns, false, false).await
}

/// Commit indexes and their fragment coverage in the same detached table
/// version. The release catalog publishes only that version and its journal cut.
async fn build(
    mut dataset: Dataset,
    columns: &[&str],
    sealed: bool,
    force: bool,
) -> Result<Dataset> {
    let current = dataset.load_indices().await?;
    let mut builds = Vec::new();
    let mut removals = Vec::new();
    let mut built_filter = false;
    for &column in columns {
        let name = format!("{column}_btree");
        let filtered = column == "identity_key" && tiered()?;
        let prior: Vec<_> = current.iter().filter(|idx| idx.name == name).collect();
        let mut rebuild = force || prior.iter().any(|idx| idx.fragment_bitmap.is_none());
        if filtered && !prior.is_empty() {
            rebuild |= !matches_filter(&coverage(&dataset).await?, sealed);
        }
        let mut fragments = Vec::new();
        for fragment in dataset.fragments().iter() {
            let id = u32::try_from(fragment.id)?;
            if rebuild
                || !prior.iter().any(|idx| {
                    idx.fragment_bitmap
                        .as_ref()
                        .is_some_and(|ids| ids.contains(id))
                })
            {
                fragments.push(id);
            }
        }
        if fragments.is_empty() {
            continue;
        }
        if !filtered && !rebuild {
            let weights: Vec<_> = prior
                .iter()
                .map(|i| i.fragment_bitmap.as_ref().unwrap().len())
                .collect();
            let selected = merge_group(&weights, fragments.len() as u64);
            if !selected.is_empty() {
                let mut covered = BTreeSet::new();
                for pos in selected {
                    let old = prior[pos];
                    covered.extend(old.fragment_bitmap.as_ref().unwrap().iter());
                    removals.push(old.clone());
                }
                // A segment can retain addresses for fragments removed at this
                // cut. Only live fragments may enter the new Lance build.
                fragments.extend(
                    dataset
                        .fragments()
                        .iter()
                        .map(|f| f.id as u32)
                        .filter(|id| covered.contains(id)),
                );
            }
        }
        let mut params = ScalarIndexParams::default();
        if filtered {
            params = params.with_params(
                &json!({"membership_filter": if sealed { "ribbon" } else { "cuckoo" }}),
            );
            built_filter = true;
        }
        if column == "replay_key" {
            params = params.with_params(&json!({"zone_size":512}));
        }
        let mut source = dataset.clone();
        builds.push(async move {
            source
                .create_index_builder(&[column], IndexType::BTree, &params)
                .name(name)
                .replace(true)
                .fragments(fragments)
                .execute_uncommitted()
                .await
        });
        if rebuild {
            removals.extend(prior.into_iter().cloned());
        }
    }
    if builds.is_empty() {
        return Ok(dataset);
    }
    // Independent columns use the same pinned rows. Limit active builders per
    // table and publish their metadata together after every build succeeds.
    let additions = stream::iter(builds).buffered(2).try_collect().await?;
    let txn = Transaction::new(
        dataset.version_id(),
        Operation::CreateIndex {
            new_indices: additions,
            removed_indices: removals,
        },
        None,
    );
    dataset = CommitBuilder::new(Arc::new(dataset))
        .with_detached(true)
        .execute(txn)
        .await?;
    if built_filter {
        let stats = coverage(&dataset).await?;
        ensure!(
            matches_filter(&stats, sealed),
            "Lance did not build the requested event membership filters"
        );
        if std::env::var_os("TRAJECTORY_IDENTITY_TRACE").is_some() {
            let segments = stats["segments"]
                .as_array()
                .context("missing Lance segment statistics")?;
            eprintln!(
                "fact_index {}",
                json!({"version":dataset.version_id(),
                "unindexed_fragments":stats["num_unindexed_fragments"],
                "segments":segments.iter().map(|s| &s["membership_filter"]).collect::<Vec<_>>() })
            );
        }
    }
    Ok(dataset)
}

/// Add a lexical segment to the detached runs version. The Lance scanner
/// evaluates uncovered fragments until the next build or compaction.
pub(crate) async fn index_json(mut dataset: Dataset, compact: bool) -> Result<Dataset> {
    let name = "document_trigram_json";
    let indices = dataset.load_indices().await?;
    let prior: Vec<_> = indices.iter().filter(|i| i.name == name).cloned().collect();
    let unknown = prior.iter().any(|i| i.fragment_bitmap.is_none());
    let mut fragments = Vec::new();
    for fragment in dataset.fragments().iter() {
        let id = u32::try_from(fragment.id)?;
        if unknown
            || !prior
                .iter()
                .any(|i| i.fragment_bitmap.as_ref().is_some_and(|f| f.contains(id)))
        {
            fragments.push(id);
        }
    }
    let threshold: usize =
        trajectory_model::setting("TRAJECTORY_LEXICAL_MIN_FRAGMENTS", "1").parse()?;
    if fragments.is_empty()
        || (!compact && !unknown && !prior.is_empty() && fragments.len() < threshold)
    {
        return Ok(dataset);
    }
    let params = ScalarIndexParams::new("trigramjson".into());
    let segment = dataset
        .create_index_builder(&["document"], IndexType::TrigramJson, &params)
        .name(name.to_owned())
        .replace(true)
        .fragments(fragments)
        .execute_uncommitted()
        .await?;
    let txn = Transaction::new(
        dataset.version_id(),
        Operation::CreateIndex {
            new_indices: vec![segment],
            removed_indices: if unknown { prior } else { Vec::new() },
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
            RecordBatch::try_from_iter([
                ("id", Arc::new(UInt32Array::from(vec![id])) as ArrayRef),
                (
                    "reverse_id",
                    Arc::new(UInt32Array::from(vec![64 - id])) as ArrayRef,
                ),
            ])
        };
        let first = batch(0)?;
        let schema = first.schema();
        let mut ds = Dataset::write(
            RecordBatchIterator::new([Ok(first)], schema),
            root.path().to_str().unwrap(),
            None,
        )
        .await?;
        ds = index_columns(ds, &["id", "reverse_id"]).await?;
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
            ds = index_columns(ds, &["id", "reverse_id"]).await?;
            if id + 1 == 8 || id + 1 == 64 {
                assert_eq!(ds.load_indices().await?.len(), 2);
            }
        }
        assert_eq!(ds.load_indices().await?.len(), 4);
        for (dataset, expected) in [(&pinned, vec![0]), (&ds, vec![0, 7, 63, 64])] {
            let mut scan = dataset.scan();
            scan.filter("id IN (0,7,62,63,64) AND reverse_id IN (0,1,57,64)")?;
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
