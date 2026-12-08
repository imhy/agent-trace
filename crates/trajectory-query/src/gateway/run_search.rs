use anyhow::{Context, Result, ensure};
use datafusion::{
    common::ScalarValue,
    dataframe::DataFrame,
    physical_plan::{
        ExecutionPlan, SendableRecordBatchStream, display::DisplayableExecutionPlan,
        execute_stream, stream::RecordBatchStreamAdapter,
    },
    prelude::{Expr, SessionContext, col, lit},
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

pub(super) fn measuring() -> bool {
    std::env::var("TRAJECTORY_MEASURE_RUN_SCAN").as_deref() == Ok("1")
}

pub(super) fn report_scan(plan: &dyn ExecutionPlan, release: Option<i64>, operation: &str) {
    fn counters(plan: &dyn ExecutionPlan, nodes: &mut Vec<serde_json::Value>) {
        if let Some(metrics) = plan.metrics() {
            let values: serde_json::Map<_, _> = [
                "rows_scanned",
                "fragments_scanned",
                "bytes_read",
                "iops",
                "requests",
            ]
            .into_iter()
            .filter_map(|name| {
                metrics
                    .sum_by_name(name)
                    .map(|value| (name.to_owned(), serde_json::json!(value.as_usize())))
            })
            .collect();
            if !values.is_empty() {
                nodes.push(serde_json::json!({"node": plan.name(), "counters": values}));
            }
        }
        for child in plan.children() {
            counters(child.as_ref(), nodes);
        }
    }
    let mut nodes = Vec::new();
    counters(plan, &mut nodes);
    let display = DisplayableExecutionPlan::with_metrics(plan);
    let report = serde_json::json!({
        "release": release, "operation": operation,
        "plan": display.indent(false).to_string(), "scan_nodes": nodes,
    });
    eprintln!("run_scan_metrics {report}");
}

/// Report metrics for the actual completed request to the local qualification runner.
pub(super) async fn execute(
    df: DataFrame,
    release: i64,
    operation: &'static str,
) -> Result<SendableRecordBatchStream> {
    if !measuring() {
        return Ok(df.execute_stream().await?);
    }
    let plan = df.create_physical_plan().await?;
    let batches = execute_stream(plan.clone(), Arc::new(df.task_ctx()))?;
    let schema = batches.schema();
    let finished = stream::poll_fn(move |_| {
        report_scan(plan.as_ref(), Some(release), operation);
        Poll::Ready(None)
    });
    Ok(Box::pin(RecordBatchStreamAdapter::new(
        schema,
        batches.chain(finished),
    )))
}

pub(super) fn eligible_runs(project: &str, hidden: &BTreeSet<String>) -> Expr {
    let scope = col("project_id").eq(lit(project.to_owned()));
    if hidden.is_empty() {
        scope
    } else {
        scope.and(col("run_id").in_list(hidden.iter().cloned().map(lit).collect(), true))
    }
}

pub(super) async fn ordered_frame(
    ctx: &SessionContext,
    filter: &RunFilter,
    eligible: Expr,
    low: &str,
    limit: usize,
    exhaustive: bool,
    probe: bool,
) -> Result<DataFrame> {
    let provider = ctx.table_provider("runs").await?;
    let mut df = ctx.read_table(provider.clone())?;
    let native = !exhaustive
        && df
            .schema()
            .as_arrow()
            .field_with_name("start_order_key")
            .is_ok();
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
        let from = key.clone().gt_eq(lit(format!("{prefix}{lower}")));
        let mut until = key.clone().lt(lit(format!("{prefix}{upper}")));
        if probe
            && let Some(table) = provider.downcast_ref::<lance::datafusion::LanceTableProvider>()
        {
            // Probe small recent appends. Larger fragments use the indexed
            // interval directly to bound reads when recent rows are ineligible.
            const MAX_PROBE_ROWS: usize = 4 * 1024;
            let order =
                lance::dataset::scanner::ColumnOrdering::asc_nulls_last("status_order_key".into());
            if let Some(bound) = table
                .dataset()
                .sample_order_bound(
                    eligible.clone().and(from.clone()).and(until.clone()),
                    order,
                    limit,
                    MAX_PROBE_ROWS,
                )
                .await?
            {
                until = key.clone().lt_eq(lit(bound));
            }
        }
        return Ok(df
            .filter(eligible.and(from).and(until))?
            .sort(vec![key.sort(true, false)])?
            .limit(0, Some(limit))?);
    }
    df = df.filter(eligible)?;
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

/// Additional run and root orders share the complete scoped key. A pinned
/// predecessor may predate these projections, so order its visible rows directly.
pub(super) fn alternate_order_frame(
    mut df: DataFrame,
    order: ordering::RunOrder,
    filter: &RunFilter,
    hidden: &BTreeSet<String>,
    low: &str,
    limit: usize,
    exhaustive: bool,
) -> Result<DataFrame> {
    if !hidden.is_empty() {
        df = df.filter(col("run_id").in_list(hidden.iter().cloned().map(lit).collect(), true))?;
    }
    if let Some(status) = &filter.status {
        df = df.filter(col("status").eq(lit(status.clone())))?;
    }
    let start = filter.start.map(crate::nanos).transpose()?;
    let end = filter.end.map(crate::nanos).transpose()?;
    if !exhaustive
        && df
            .schema()
            .field_with_unqualified_name(order.column())
            .is_ok()
    {
        // A range on the encoded timestamp excludes null starts for either time
        // predicate. Child rows have null root keys and cannot enter the range.
        let null_bound = if start.is_some() || end.is_some() {
            "z"
        } else {
            "~"
        };
        let (lower, upper) = if order.oldest() {
            (
                start.map(|ns| order.timestamp(ns)),
                end.map(|ns| order.timestamp(ns)),
            )
        } else {
            let after_ties = |ns| format!("{}~", order.timestamp(ns));
            (end.map(after_ties), start.map(after_ties))
        };
        let key = col(order.column());
        return Ok(df
            .filter(
                key.clone()
                    .gt_eq(lit(low.max(lower.as_deref().unwrap_or("")).to_owned())),
            )?
            .filter(
                key.clone()
                    .lt(lit(upper.unwrap_or_else(|| null_bound.to_owned()))),
            )?
            .sort(vec![key.sort(true, false)])?
            .limit(0, Some(limit))?);
    }
    let timestamp = |ns| {
        lit(ScalarValue::TimestampNanosecond(
            Some(ns),
            Some("UTC".into()),
        ))
    };
    if let Some(start) = start {
        df = df.filter(col("start_time").gt_eq(timestamp(start)))?;
    }
    if let Some(end) = end {
        df = df.filter(col("start_time").lt(timestamp(end)))?;
    }
    if order.roots() {
        df = df.filter(col("parent_run_id").is_null())?;
    }
    if let Some(key) = low.strip_suffix('\0') {
        df = df.filter(after_cursor(key, order)?)?;
    }
    Ok(df
        .sort(vec![
            col("start_time").sort(order.oldest(), false),
            col("run_id").sort(true, false),
            col("tenant_id").sort(true, false),
            col("project_id").sort(true, false),
            col("source_ns").sort(true, false),
            col("trace_id").sort(true, false),
        ])?
        .limit(0, Some(limit))?)
}

/// Push the same complete continuation into an exhaustive or historical scan.
/// Equal timestamps always use the ascending scoped identity in both directions.
fn after_cursor(key: &str, order: ordering::RunOrder) -> Result<Expr> {
    let mut parts = key.split_terminator('!');
    let stamp = parts.next().context("missing cursor timestamp")?;
    let mut identity = Vec::with_capacity(5);
    for field in ["run_id", "tenant_id", "project_id", "source_ns", "trace_id"] {
        let bytes = hex::decode(parts.next().context("missing cursor identity")?)?;
        identity.push((col(field), lit(String::from_utf8(bytes)?)));
    }
    ensure!(parts.next().is_none(), "invalid cursor identity");
    let ties = identity
        .into_iter()
        .rev()
        .fold(lit(false), |later, (field, value)| {
            field
                .clone()
                .gt(value.clone())
                .or(field.eq(value).and(later))
        });
    let start = col("start_time");
    if stamp == "z" {
        return Ok(start.is_null().and(ties));
    }
    let encoded = u64::from_str_radix(stamp, 16)?;
    let ns = ((if order.oldest() { encoded } else { !encoded }) ^ (1 << 63)) as i64;
    let time = lit(ScalarValue::TimestampNanosecond(
        Some(ns),
        Some("UTC".into()),
    ));
    let later = if order.oldest() {
        start.clone().gt(time.clone())
    } else {
        start.clone().lt(time.clone())
    };
    Ok(start
        .clone()
        .is_null()
        .or(later)
        .or(start.eq(time).and(ties)))
}
