use anyhow::Result;
use datafusion::{
    common::ScalarValue,
    dataframe::DataFrame,
    physical_plan::{
        SendableRecordBatchStream, display::DisplayableExecutionPlan, execute_stream,
        stream::RecordBatchStreamAdapter,
    },
    prelude::{col, lit},
};
use futures::{StreamExt, stream};
use serde::{Deserialize, Serialize};
use std::collections::BTreeSet;
use std::{sync::Arc, task::Poll};
use trajectory_trace::ordering;

#[derive(Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct RunFilter {
    pub(super) status: Option<String>,
    pub(super) start: Option<chrono::DateTime<chrono::Utc>>,
    pub(super) end: Option<chrono::DateTime<chrono::Utc>>,
}

/// Report metrics for the actual completed request to the local qualification runner.
pub(super) async fn execute(
    df: DataFrame,
    release: i64,
    operation: &'static str,
) -> Result<SendableRecordBatchStream> {
    if std::env::var("TRAJECTORY_MEASURE_RUN_SCAN").as_deref() != Ok("1") {
        return Ok(df.execute_stream().await?);
    }
    let plan = df.create_physical_plan().await?;
    let batches = execute_stream(plan.clone(), Arc::new(df.task_ctx()))?;
    let schema = batches.schema();
    let finished = stream::poll_fn(move |_| {
        let display = DisplayableExecutionPlan::with_metrics(plan.as_ref());
        let report = serde_json::json!({
            "release": release, "operation": operation, "plan": display.indent(false).to_string()
        });
        eprintln!("run_scan_metrics {report}");
        Poll::Ready(None)
    });
    Ok(Box::pin(RecordBatchStreamAdapter::new(
        schema,
        batches.chain(finished),
    )))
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
    // On newer cuts one B-tree interval covers exactly one status and the
    // requested UTC interval. The complete scoped key orders ties within it.
    if let Some(status) = &filter.status
        && native
        && df
            .schema()
            .as_arrow()
            .field_with_name("status_order_key")
            .is_ok()
    {
        let prefix = ordering::component(status);
        let mut lower = low.to_owned();
        if let Some(end) = filter.end {
            lower = lower.max(format!("{}~", ordering::newest_first(crate::nanos(end)?)));
        }
        let upper = match filter.start {
            Some(start) => format!("{}~", ordering::newest_first(crate::nanos(start)?)),
            None if filter.end.is_some() => "z".to_owned(), // Time predicates exclude null starts.
            None => "~".to_owned(),
        };
        let key = col("status_order_key");
        return Ok(df
            .filter(key.clone().gt_eq(lit(format!("{prefix}{lower}"))))?
            .filter(key.clone().lt(lit(format!("{prefix}{upper}"))))?
            .sort(vec![key.sort(true, false)])?
            .limit(0, Some(limit))?);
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
