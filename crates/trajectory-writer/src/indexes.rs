use anyhow::{Context, Result, ensure};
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
use std::sync::Arc;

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
    let mut additions = Vec::new();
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
        let mut params = ScalarIndexParams::default();
        if filtered {
            params = params.with_params(
                &json!({"membership_filter": if sealed { "ribbon" } else { "cuckoo" }}),
            );
            built_filter = true;
        }
        additions.push(
            dataset
                .create_index_builder(&[column], IndexType::BTree, &params)
                .name(name)
                .replace(true)
                .fragments(fragments)
                .execute_uncommitted()
                .await?,
        );
        if rebuild {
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
