//! Publish membership and feedback winners at the same cut as the admitted observations.
//! Tombstones participate in arbitration so late lower revisions cannot resurrect a value.
use super::{changes, read_rows, seal};
use anyhow::{Context, Result};
use datafusion::prelude::{Expr, col, lit};
use serde_json::Value;
use std::{cmp::Reverse, collections::BTreeMap};
use trajectory_catalog::{TableVersion, Tables};
use trajectory_model::{
    Storage,
    experiment::{self, CURRENT_FEEDBACK, MEMBERSHIP},
};

#[derive(Clone, Copy)]
pub(super) enum Projection {
    Feedback,
    Membership,
}

impl Projection {
    pub fn table(self) -> &'static str {
        match self {
            Self::Feedback => CURRENT_FEEDBACK,
            Self::Membership => MEMBERSHIP,
        }
    }
    fn kinds(self) -> &'static [&'static str] {
        match self {
            Self::Feedback => &["feedback"],
            Self::Membership => &["example", "repetition"],
        }
    }
}

type Priority = (Reverse<i64>, i64, i64, i64);
fn priority(row: &Value) -> Result<Priority> {
    let number = |k: &str| {
        row[k]
            .as_i64()
            .context("invalid observation revision or receipt")
    };
    Ok((
        Reverse(number("revision")?),
        number("partition")?,
        number("batch_seq")?,
        number("ordinal")?,
    ))
}

pub(super) async fn delta(
    projection: Projection,
    storage: &Storage,
    previous: Option<&TableVersion>,
    observations: Option<&TableVersion>,
    incoming: &[Value],
) -> Result<(Option<Expr>, Vec<Value>)> {
    let kinds = projection.kinds();
    let mut affected = Vec::new();
    if previous.is_none()
        && let Some(source) = observations
    {
        affected = read_rows(
            storage,
            source,
            &[],
            Some(col("kind").in_list(kinds.iter().copied().map(lit).collect(), false)),
        )
        .await?;
    }
    affected.extend(
        incoming
            .iter()
            .filter(|r| r["kind"].as_str().is_some_and(|kind| kinds.contains(&kind)))
            .cloned(),
    );
    if affected.is_empty() {
        return Ok((None, vec![]));
    }
    let mut winners: BTreeMap<String, (Priority, Value)> = BTreeMap::new();
    fn record(winners: &mut BTreeMap<String, (Priority, Value)>, mut row: Value) -> Result<()> {
        row.as_object_mut()
            .context("invalid observation row")?
            .remove("_rowaddr");
        let id = row["identity_key"]
            .as_str()
            .context("missing observation identity")?
            .to_owned();
        let rank = priority(&row)?;
        if winners.get(&id).is_none_or(|(old, _)| rank < *old) {
            if row["kind"] != "example" {
                let text = |k: &str| row[k].as_str().context("missing observation subject");
                row["subject_key"] = Value::String(experiment::subject_key(
                    text("source_ns")?,
                    text("trace_id")?,
                    text("run_id")?,
                )?);
            }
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
    for projection in [Projection::Feedback, Projection::Membership] {
        let name = projection.table();
        if !manifest.contains_key(name)
            && let Some(raw) = manifest.get(experiment::TABLE)
        {
            let (_, rows) = delta(projection, storage, None, Some(raw), &[]).await?;
            let uri = format!("s3://{}/{root}/{name}.lance", storage.bucket);
            let table = seal(storage, &uri, name, None, None, rows).await?;
            manifest.insert(name.into(), table);
        }
    }
    Ok(())
}
