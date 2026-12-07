//! Counts of all terminal attempts let a correction remove a window's last row.
use anyhow::{Context, Result, ensure};
use chrono::{DateTime, Utc};
use datafusion::{
    common::ScalarValue,
    prelude::{Expr, col, lit},
};
use serde_json::{Value, json};
use std::collections::BTreeMap;

#[derive(Default)]
pub struct Windows(BTreeMap<i64, (i64, i64)>);

fn accumulate(totals: &mut BTreeMap<i64, (i64, i64)>, edges: &[Value], sign: i64) -> Result<()> {
    for edge in edges
        .iter()
        .filter(|e| e["kind"] == "attempt_of" && !e["end_time"].is_null())
    {
        let t: DateTime<Utc> = edge["end_time"]
            .as_str()
            .context("missing end time")?
            .parse()?;
        let bucket = trajectory_model::five_minute_window(t.timestamp());
        let value = totals.entry(bucket).or_default();
        value.0 += sign;
        if matches!(edge["status"].as_str(), Some("error" | "timeout")) {
            value.1 += sign;
        }
    }
    Ok(())
}

impl Windows {
    /// Rebase corrected windows on every contributing member at the predecessor cut.
    pub fn reset_windows(
        &mut self,
        windows: &std::collections::BTreeSet<i64>,
        members: &[Value],
    ) -> Result<()> {
        let mut base = Self::restore(members)?;
        for window in windows {
            if let Some(population) = base.0.remove(window) {
                self.0.insert(*window, population);
            } else {
                self.0.remove(window);
            }
        }
        Ok(())
    }

    pub fn restore(edges: &[Value]) -> Result<Self> {
        let mut state = Self::default();
        accumulate(&mut state.0, edges, 1)?;
        Ok(state)
    }
    pub fn change(
        &mut self,
        project: &str,
        old: &[Value],
        new: &[Value],
    ) -> Result<(Option<Expr>, Vec<Value>)> {
        let mut diff = BTreeMap::new();
        accumulate(&mut diff, old, -1)?;
        accumulate(&mut diff, new, 1)?;
        let mut remove = Vec::new();
        let mut rows = Vec::new();
        for (bucket, (all, errors)) in diff {
            let previous = self.0.get(&bucket).copied().unwrap_or_default();
            let next = (previous.0 + all, previous.1 + errors);
            ensure!(next.0 >= next.1 && next.1 >= 0, "invalid aggregate delta");
            if next.0 > 0 {
                self.0.insert(bucket, next);
            } else {
                self.0.remove(&bucket);
            }
            if previous.1 == next.1 && (previous.0 > 0) == (next.0 > 0) {
                continue;
            }
            let start = DateTime::<Utc>::from_timestamp(bucket, 0).context("invalid bucket")?;
            if previous.0 > 0 {
                remove.push(lit(ScalarValue::TimestampNanosecond(
                    Some(
                        start
                            .timestamp_nanos_opt()
                            .context("window outside nanos")?,
                    ),
                    Some("UTC".into()),
                )));
            }
            if next.0 > 0 {
                rows.push(json!({"project_id":project,"window_start":start,"error_count":next.1}));
            }
        }
        Ok((
            (!remove.is_empty()).then(|| col("window_start").in_list(remove, false)),
            rows,
        ))
    }
}
