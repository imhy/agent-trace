//! Rebuild the pinned replay B-tree's existing fragment groups with a new zone size.
use anyhow::{Context, Result, ensure};
use lance::{
    dataset::{
        CommitBuilder,
        builder::DatasetBuilder,
        transaction::{Operation, Transaction},
    },
    index::DatasetIndexExt,
};
use lance_index::{IndexType, scalar::ScalarIndexParams};
use serde_json::json;
use std::{
    collections::{BTreeMap, BTreeSet},
    sync::Arc,
};
use trajectory_catalog::TableVersion;
use trajectory_model::Storage;

#[tokio::main]
async fn main() -> Result<()> {
    let mut args = std::env::args().skip(1);
    let input: BTreeMap<String, TableVersion> =
        serde_json::from_slice(&std::fs::read(args.next().context("input pins")?)?)?;
    let zone: u64 = args.next().context("zone size")?.parse()?;
    ensure!(
        zone > 0 && args.next().is_none(),
        "expected a pins file and a positive zone size"
    );
    let storage = Storage::from_env();
    let mut arms = BTreeMap::new();
    for (cut, pin) in input {
        let mut ds = DatasetBuilder::from_uri(&pin.uri)
            .with_version(pin.version)
            .with_storage_options(storage.options())
            .load()
            .await?;
        let meta = ds.load_indices().await?;
        let prior: Vec<_> = meta
            .iter()
            .filter(|m| m.name == "replay_key_btree")
            .cloned()
            .collect();
        ensure!(!prior.is_empty(), "missing replay B-tree");
        let active: BTreeSet<_> = ds.fragments().iter().map(|f| f.id as u32).collect();
        let params = ScalarIndexParams::default().with_params(&json!({"zone_size": zone}));
        let mut built = Vec::new();
        let mut sizes = Vec::new();
        for index in &prior {
            let fragments: Vec<_> = index
                .fragment_bitmap
                .as_ref()
                .context("unknown coverage")?
                .iter()
                .filter(|id| active.contains(id))
                .collect();
            if fragments.is_empty() {
                continue;
            }
            sizes.push(fragments.len());
            built.push(
                ds.create_index_builder(&["replay_key"], IndexType::BTree, &params)
                    .name("replay_key_btree".to_owned())
                    .replace(true)
                    .fragments(fragments)
                    .execute_uncommitted()
                    .await?,
            );
        }
        let transaction = Transaction::new(
            ds.version_id(),
            Operation::CreateIndex {
                new_indices: built,
                removed_indices: prior,
            },
            None,
        );
        let next = CommitBuilder::new(Arc::new(ds))
            .with_detached(true)
            .execute(transaction)
            .await?;
        arms.insert(
            cut,
            json!({
                "pin": {"uri": pin.uri, "version": next.version_id()},
                "fragment_groups": sizes,
                "zone_size": zone
            }),
        );
    }
    println!("{}", serde_json::to_string(&arms)?);
    Ok(())
}
