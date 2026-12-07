//! Rebase the old and new output windows of a corrected winning contribution.
use anyhow::Result;
use datafusion::prelude::{col, lit};
use serde_json::Value;
use std::collections::{BTreeMap, BTreeSet};
use trajectory_catalog::TableVersion;
use trajectory_model::{STREAM_WINDOW, Storage};

#[derive(Clone, Copy)]
pub(super) enum Stream {
    RunLatency,
    ToolErrors,
}

#[derive(PartialEq)]
enum Contribution<'a> {
    Duration(&'a Value, &'a Value),
    Error(bool),
}

impl Stream {
    fn member(self, row: &Value) -> bool {
        matches!(self, Self::RunLatency) || row["kind"] == "attempt_of"
    }

    fn contribution(self, row: &Value) -> (Option<i64>, Contribution<'_>) {
        let value = match self {
            Self::RunLatency => Contribution::Duration(&row["start_time"], &row["end_time"]),
            Self::ToolErrors => {
                Contribution::Error(matches!(row["status"].as_str(), Some("error" | "timeout")))
            }
        };
        (row[STREAM_WINDOW].as_i64(), value)
    }

    pub(super) fn changed_windows(self, old: &[Value], new: &[Value]) -> BTreeSet<i64> {
        fn key(row: &Value) -> [&str; 4] {
            ["source_ns", "trace_id", "run_id", "from_id"]
                .map(|field| row[field].as_str().unwrap_or_default())
        }
        // New identities use the additive path. Previously visible members can
        // move to another window, disappear or change their value in place.
        let mut prior: BTreeMap<_, _> = old
            .iter()
            .filter(|row| self.member(row))
            .map(|row| (key(row), self.contribution(row)))
            .collect();
        let mut windows = BTreeSet::new();
        for row in new.iter().filter(|row| self.member(row)) {
            if let Some(previous) = prior.remove(&key(row)) {
                let current = self.contribution(row);
                if previous != current {
                    windows.extend(previous.0);
                    windows.extend(current.0);
                }
            }
        }
        windows.extend(prior.into_values().filter_map(|(window, _)| window));
        windows
    }
}

pub(super) async fn members(
    storage: &Storage,
    table: &TableVersion,
    windows: &BTreeSet<i64>,
    fields: &[&str],
) -> Result<Vec<Value>> {
    if windows.is_empty() {
        return Ok(Vec::new());
    }
    let filter = col(STREAM_WINDOW).in_list(windows.iter().copied().map(lit).collect(), false);
    super::read_rows(storage, table, fields, Some(filter)).await
}
