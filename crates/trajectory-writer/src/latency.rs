//! Retractable DDSketch buckets over winning completed run revisions.
use anyhow::{Context, Result, ensure};
use arrow_schema::{DataType, Field, Schema};
use chrono::{DateTime, Utc};
use datafusion::prelude::{Expr, col, lit};
use serde_json::{Value, json};
use std::{collections::BTreeMap, sync::Arc};

const ALPHA: f64 = 0.01;
pub const MAPPING: &str = "log-v1/ns/0.01";

pub fn schema() -> Arc<Schema> {
    use DataType::{Float64, Int64, Utf8};
    Arc::new(Schema::new(vec![
        Field::new("project_id", Utf8, false),
        Field::new("window_epoch_s", Int64, false),
        Field::new("mapping", Utf8, false),
        Field::new("buckets", Utf8, false),
        Field::new("sample_count", Int64, false),
        Field::new("p50_ns", Float64, true),
        Field::new("p95_ns", Float64, true),
        Field::new("p99_ns", Float64, true),
    ]))
}

type Bins = BTreeMap<i32, i64>;
#[derive(Default)]
pub struct Histogram(BTreeMap<i64, Bins>);

fn sample(row: &Value) -> Result<Option<(i64, i32)>> {
    let (Some(start), Some(end)) = (row["start_time"].as_str(), row["end_time"].as_str()) else {
        return Ok(None);
    };
    let start: DateTime<Utc> = start.parse()?;
    let end: DateTime<Utc> = end.parse()?;
    let ns = (end - start)
        .num_nanoseconds()
        .context("duration outside nanosecond range")?;
    ensure!(ns >= 0, "negative run duration");
    let gamma = (1.0 + ALPHA) / (1.0 - ALPHA);
    let key = if ns == 0 {
        i32::MIN
    } else {
        ((ns as f64).ln() / gamma.ln()).ceil() as i32
    };
    Ok(Some((
        trajectory_model::five_minute_window(end.timestamp()),
        key,
    )))
}
fn accumulate(diff: &mut BTreeMap<i64, Bins>, rows: &[Value], sign: i64) -> Result<()> {
    for row in rows {
        if let Some((window, key)) = sample(row)? {
            *diff.entry(window).or_default().entry(key).or_default() += sign;
        }
    }
    Ok(())
}
fn quantile(bins: &Bins, rank: i64) -> Option<f64> {
    let mut total = 0;
    for (&key, &count) in bins {
        total += count;
        if total >= rank {
            return Some(if key == i32::MIN {
                0.0
            } else {
                (1.0 - ALPHA) * ((1.0 + ALPHA) / (1.0 - ALPHA)).powi(key)
            });
        }
    }
    None
}
fn row(project: &str, window: i64, bins: &Bins) -> Result<Value> {
    let count: i64 = bins.values().sum();
    let q = |p: i64| quantile(bins, (count * p + 99) / 100);
    Ok(
        json!({"project_id":project,"window_epoch_s":window,"mapping":MAPPING,
        "buckets":serde_json::to_string(bins)?,"sample_count":count,"p50_ns":q(50),"p95_ns":q(95),"p99_ns":q(99)}),
    )
}
impl Histogram {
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
                if let Some(bins) = self.0.get_mut(window) {
                    bins.clear();
                }
            }
        }
        Ok(())
    }

    pub fn snapshot(&self, project: &str) -> Result<Vec<Value>> {
        self.0
            .iter()
            .map(|(window, bins)| row(project, *window, bins))
            .collect()
    }
    pub fn restore(rows: &[Value]) -> Result<Self> {
        let mut state = Self::default();
        accumulate(&mut state.0, rows, 1)?;
        Ok(state)
    }
    pub fn restore_empty(&mut self, windows: &[Value]) -> Result<()> {
        for row in windows {
            self.0
                .entry(
                    row["window_epoch_s"]
                        .as_i64()
                        .context("missing latency window")?,
                )
                .or_default();
        }
        Ok(())
    }
    /// A restart reconstructs population from pinned runs. Compare every window, including
    /// unaffected windows, before reusing the predecessor's sealed table.
    pub fn matches_sealed(&self, rows: &[Value]) -> bool {
        let mut seen = std::collections::BTreeSet::new();
        rows.len() == self.0.len()
            && rows.iter().all(|row| {
                let Some(window) = row["window_epoch_s"].as_i64() else {
                    return false;
                };
                let Some(bins) = self.0.get(&window) else {
                    return false;
                };
                seen.insert(window)
                    && row["mapping"] == MAPPING
                    && row["sample_count"].as_i64() == Some(bins.values().sum())
                    && row["buckets"]
                        .as_str()
                        .and_then(|s| serde_json::from_str::<Bins>(s).ok())
                        .as_ref()
                        == Some(bins)
            })
    }
    pub fn change(
        &mut self,
        project: &str,
        old: &[Value],
        new: &[Value],
    ) -> Result<(Option<Expr>, Vec<Value>)> {
        let mut diff = BTreeMap::new();
        accumulate(&mut diff, old, -1)?;
        trajectory_model::crash_checkpoint("after-latency-retraction");
        accumulate(&mut diff, new, 1)?;
        let mut remove = Vec::new();
        let mut rows = Vec::new();
        for (window, delta) in diff {
            if delta.values().all(|n| *n == 0) {
                continue;
            }
            if self.0.contains_key(&window) {
                remove.push(lit(window));
            }
            let bins = self.0.entry(window).or_default();
            for (key, n) in delta {
                let v = bins.entry(key).or_default();
                *v += n;
                ensure!(*v >= 0, "negative latency bucket requires a pinned rebuild");
            }
            bins.retain(|_, n| *n > 0);
            rows.push(row(project, window, bins)?);
        }
        Ok((
            (!remove.is_empty()).then(|| col("window_epoch_s").in_list(remove, false)),
            rows,
        ))
    }
}
