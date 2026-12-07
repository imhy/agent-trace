//! Publish the winning feedback revision at the same cut as raw observations.
//! Tombstones participate in arbitration so late lower revisions cannot resurrect a value.
use super::{changes, read_rows, seal};
use anyhow::{Context, Result};
use datafusion::prelude::{Expr, col, lit};
use serde_json::Value;
use std::{cmp::Reverse, collections::BTreeMap};
use trajectory_catalog::{TableVersion, Tables};
use trajectory_model::{
    Storage,
    experiment::{self, CURRENT_FEEDBACK},
};

type Priority = (Reverse<i64>, i64, i64, i64);
fn priority(row: &Value) -> Result<Priority> {
    let number = |k: &str| {
        row[k]
            .as_i64()
            .context("invalid feedback revision or receipt")
    };
    Ok((
        Reverse(number("revision")?),
        number("partition")?,
        number("batch_seq")?,
        number("ordinal")?,
    ))
}

pub(super) async fn delta(
    storage: &Storage,
    previous: Option<&TableVersion>,
    observations: Option<&TableVersion>,
    incoming: &[Value],
) -> Result<(Option<Expr>, Vec<Value>)> {
    let mut affected = Vec::new();
    if previous.is_none()
        && let Some(source) = observations
    {
        affected = read_rows(storage, source, &[], Some(col("kind").eq(lit("feedback")))).await?;
    }
    affected.extend(incoming.iter().filter(|r| r["kind"] == "feedback").cloned());
    if affected.is_empty() {
        return Ok((None, vec![]));
    }
    let mut winners: BTreeMap<String, (Priority, Value)> = BTreeMap::new();
    fn record(winners: &mut BTreeMap<String, (Priority, Value)>, mut row: Value) -> Result<()> {
        row.as_object_mut()
            .context("invalid feedback row")?
            .remove("_rowaddr");
        let id = row["identity_key"]
            .as_str()
            .context("missing feedback identity")?
            .to_owned();
        let rank = priority(&row)?;
        if winners.get(&id).is_none_or(|(old, _)| rank < *old) {
            let text = |k: &str| row[k].as_str().context("missing feedback subject");
            row["subject_key"] = Value::String(experiment::subject_key(
                text("source_ns")?,
                text("trace_id")?,
                text("run_id")?,
            )?);
            winners.insert(id, (rank, row));
        }
        Ok(())
    }
    for row in affected {
        record(&mut winners, row)?;
    }
    let old = if let Some(table) = previous {
        let keys = winners.keys().cloned().map(lit).collect();
        read_rows(
            storage,
            table,
            &[],
            Some(col("identity_key").in_list(keys, false)),
        )
        .await?
    } else {
        Vec::new()
    };
    for row in &old {
        record(&mut winners, row.clone())?;
    }
    changes(
        old,
        winners.into_values().map(|(_, row)| row).collect(),
        &["identity_key"],
        &[],
    )
}

pub(super) async fn bootstrap(storage: &Storage, root: &str, manifest: &mut Tables) -> Result<()> {
    if !manifest.contains_key(CURRENT_FEEDBACK)
        && let Some(raw) = manifest.get(experiment::TABLE)
    {
        let (_, rows) = delta(storage, None, Some(raw), &[]).await?;
        let uri = format!("s3://{}/{root}/{CURRENT_FEEDBACK}.lance", storage.bucket);
        let table = seal(storage, &uri, CURRENT_FEEDBACK, None, None, rows).await?;
        manifest.insert(CURRENT_FEEDBACK.into(), table);
    }
    Ok(())
}
