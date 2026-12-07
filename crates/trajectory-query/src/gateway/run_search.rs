use anyhow::Result;
use datafusion::{
    common::ScalarValue,
    dataframe::DataFrame,
    prelude::{col, lit},
};
use serde::{Deserialize, Serialize};
use std::collections::BTreeSet;
use trajectory_trace::ordering;

#[derive(Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct RunFilter {
    pub(super) status: Option<String>,
    pub(super) start: Option<chrono::DateTime<chrono::Utc>>,
    pub(super) end: Option<chrono::DateTime<chrono::Utc>>,
}

pub(super) fn ordered_frame(
    mut df: DataFrame,
    filter: &RunFilter,
    hidden: &BTreeSet<String>,
    low: &str,
    limit: usize,
    exhaustive: bool,
) -> Result<DataFrame> {
    let native = !exhaustive
        && df
            .schema()
            .as_arrow()
            .field_with_name("start_order_key")
            .is_ok();
    if !hidden.is_empty() {
        df = df.filter(col("run_id").in_list(hidden.iter().cloned().map(lit).collect(), true))?;
    }
    if let Some(status) = &filter.status {
        df = df.filter(col("status").eq(lit(status.clone())))?;
    }
    let mut lower = low.to_owned();
    let timestamp = |ns| {
        lit(ScalarValue::TimestampNanosecond(
            Some(ns),
            Some("UTC".into()),
        ))
    };
    if let Some(start) = filter.start {
        let ns = crate::nanos(start)?;
        df = df.filter(col("start_time").gt_eq(timestamp(ns)))?;
        if native {
            df = df.filter(
                col("start_order_key").lt(lit(format!("{}~", ordering::newest_first(ns)))),
            )?;
        }
    }
    if let Some(end) = filter.end {
        let ns = crate::nanos(end)?;
        df = df.filter(col("start_time").lt(timestamp(ns)))?;
        lower = lower.max(format!("{}~", ordering::newest_first(ns)));
    }
    if native {
        df = df
            .filter(col("start_order_key").gt_eq(lit(lower)))?
            .sort(vec![col("start_order_key").sort(true, false)])?
            .limit(0, Some(limit))?;
    } else if low.is_empty() {
        df = df
            .sort(vec![
                col("start_time").sort(false, false),
                col("run_id").sort(true, false),
                col("tenant_id").sort(true, false),
                col("project_id").sort(true, false),
                col("source_ns").sort(true, false),
                col("trace_id").sort(true, false),
            ])?
            .limit(0, Some(limit))?;
    }
    Ok(df)
}
