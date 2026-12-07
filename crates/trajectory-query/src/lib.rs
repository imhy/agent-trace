//! Read-only Flight SQL and trace reads at a catalog-pinned release.
mod gateway;
mod handles;
pub mod search;
use anyhow::{Context, Result, ensure};
use arrow_array::RecordBatch;
use chrono::{DateTime, Utc};
pub use gateway::serve;
use serde_json::Value;

macro_rules! failed_query {
    ($projection:literal) => {
        concat!("SELECT ", $projection, " FROM trajectory.runs
    WHERE project_id = $1 AND status = 'error' AND start_time >= $2 AND start_time < $3
    ORDER BY start_time DESC NULLS LAST, run_id ASC, tenant_id ASC, project_id ASC, source_ns ASC, trace_id ASC LIMIT 20")
    };
}
pub const FAILED_RUNS: &str = failed_query!("run_id, start_time");
pub const FAILED_IDENTITIES: &str =
    failed_query!("run_id, start_time, tenant_id, project_id, source_ns, trace_id");

pub fn release_id(label: &str) -> Result<i64> {
    if label == "LIVE" {
        return Ok(0);
    }
    if let Some(id) = label.strip_prefix('L') {
        let n: i64 = id.parse()?;
        ensure!(n > 0, "invalid live pin");
        return Ok(-n);
    }
    let n: i64 = label
        .strip_prefix('R')
        .context("expected release ID such as R1")?
        .parse()?;
    ensure!(n > 0, "release ID must be positive");
    Ok(n)
}

pub fn release_label(id: i64) -> String {
    if id == 0 {
        "LIVE".into()
    } else if id < 0 {
        format!("L{}", id.unsigned_abs())
    } else {
        format!("R{id}")
    }
}

pub fn rows(batches: &[RecordBatch]) -> Result<Vec<Value>> {
    let mut json = arrow_json::ArrayWriter::new(Vec::new());
    for batch in batches {
        json.write(batch)?;
    }
    json.finish()?;
    Ok(serde_json::from_slice(&json.into_inner())?)
}

pub fn nanos(t: DateTime<Utc>) -> Result<i64> {
    t.timestamp_nanos_opt()
        .context("timestamp outside nanosecond range")
}
