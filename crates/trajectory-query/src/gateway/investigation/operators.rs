//! Physical plan nodes for the fixed, authorized investigation query shapes.
use super::{Gateway, Reader, RunFilter};
use anyhow::{Context, Result};
use arrow_array::{Array, RecordBatch, StringArray};
use datafusion::prelude::SessionContext;
use datafusion::{
    arrow::datatypes::{DataType, Field, Schema},
    common::{DataFusionError, Result as DfResult},
    execution::TaskContext,
    physical_plan::{
        DisplayAs, DisplayFormatType, ExecutionPlan, PlanProperties, SendableRecordBatchStream,
        collect, displayable, empty::EmptyExec, stream::RecordBatchStreamAdapter,
    },
};
use futures::{FutureExt, future::BoxFuture};
use serde_json::{Value, json};
use std::{collections::BTreeMap, fmt, sync::Arc};
use trajectory_trace::ordering;

type Plan = Arc<dyn ExecutionPlan>;
type Evaluation = Arc<dyn Fn(Vec<Value>) -> BoxFuture<'static, Result<Vec<Value>>> + Send + Sync>;
struct Node {
    name: &'static str,
    inputs: Vec<Plan>,
    eval: Evaluation,
    properties: Arc<PlanProperties>,
}
impl fmt::Debug for Node {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        f.write_str(self.name)
    }
}
impl DisplayAs for Node {
    fn fmt_as(&self, _: DisplayFormatType, f: &mut fmt::Formatter) -> fmt::Result {
        f.write_str(self.name)
    }
}
impl ExecutionPlan for Node {
    fn name(&self) -> &'static str {
        self.name
    }
    fn properties(&self) -> &Arc<PlanProperties> {
        &self.properties
    }
    fn children(&self) -> Vec<&Plan> {
        self.inputs.iter().collect()
    }
    fn with_new_children(self: Arc<Self>, inputs: Vec<Plan>) -> DfResult<Plan> {
        if inputs.len() != self.inputs.len() {
            return Err(DataFusionError::Plan(
                "wrong investigation node arity".into(),
            ));
        }
        Ok(Arc::new(Self {
            name: self.name,
            inputs,
            eval: self.eval.clone(),
            properties: self.properties.clone(),
        }))
    }
    fn execute(
        &self,
        partition: usize,
        context: Arc<TaskContext>,
    ) -> DfResult<SendableRecordBatchStream> {
        if partition != 0 {
            return Err(DataFusionError::Execution(
                "invalid investigation partition".into(),
            ));
        }
        let schema = self.schema();
        let output = schema.clone();
        let eval = self.eval.clone();
        let children = self.inputs.clone();
        let future = async move {
            let mut rows = vec![];
            for child in children {
                rows.extend(
                    unpack(&collect(child, context.clone()).await?)
                        .map_err(|e| DataFusionError::External(e.into()))?,
                );
            }
            let values = eval(rows)
                .await
                .map_err(|e| DataFusionError::External(e.into()))?;
            let array = StringArray::from_iter_values(values.iter().map(Value::to_string));
            Ok(RecordBatch::try_new(output, vec![Arc::new(array)])?)
        };
        Ok(Box::pin(RecordBatchStreamAdapter::new(
            schema,
            futures::stream::once(future),
        )))
    }
}
fn node(name: &'static str, inputs: Vec<Plan>, eval: Evaluation) -> Plan {
    let schema = Arc::new(Schema::new(vec![Field::new(
        "evidence",
        DataType::Utf8,
        false,
    )]));
    Arc::new(Node {
        name,
        inputs,
        eval,
        properties: EmptyExec::new(schema).properties().clone(),
    })
}
fn unpack(batches: &[RecordBatch]) -> Result<Vec<Value>> {
    let mut rows = vec![];
    for b in batches {
        let col = b
            .column(0)
            .as_any()
            .downcast_ref::<StringArray>()
            .context("missing evidence column")?;
        for s in col.iter().flatten() {
            rows.push(serde_json::from_str(s)?);
        }
    }
    Ok(rows)
}
pub(super) fn enabled(request: Option<bool>) -> bool {
    request.unwrap_or_else(|| {
        trajectory_model::setting("TRAJECTORY_PHYSICAL_OPERATORS", "off") == "on"
    })
}
pub(super) fn visible<F, Fut>(read: F) -> Plan
where
    F: Fn() -> Fut + Send + Sync + 'static,
    Fut: std::future::Future<Output = Result<Vec<Value>>> + Send + 'static,
{
    node(
        "VisibleRunScanExec",
        vec![],
        Arc::new(move |_| read().boxed()),
    )
}
pub(super) fn exists<F>(scan: Plan, join: F) -> Plan
where
    F: Fn(Vec<Value>) -> Result<Value> + Send + Sync + 'static,
{
    node(
        "ScopedExistsSemiJoinExec",
        vec![scan],
        Arc::new(move |rows| futures::future::ready(join(rows).map(|v| vec![v])).boxed()),
    )
}
pub(super) async fn execute(plan: Plan) -> Result<(Vec<Value>, String)> {
    let explain = displayable(plan.as_ref()).indent(false).to_string();
    let batches = collect(plan, SessionContext::new().task_ctx()).await?;
    Ok((unpack(&batches)?, explain))
}

pub(super) async fn topk(
    server: &super::Server,
    reader: &Reader,
    cuts: &BTreeMap<String, i64>,
    low: &str,
    filter: &RunFilter,
    limit: usize,
) -> Result<(BTreeMap<String, Value>, String)> {
    let mut scans = vec![];
    for (scope, id) in cuts {
        let gateway = server.project(reader, scope)?.clone();
        let reader = reader.clone();
        let id = *id;
        let low = low.to_owned();
        let filter = filter.clone();
        scans.push(visible(move || {
            let g = gateway.clone();
            let r = reader.clone();
            let low = low.clone();
            let filter = filter.clone();
            async move {
                let page = ordered(&g, &r, id, &low, &filter, limit, false).await?;
                Ok(page
                    .into_iter()
                    .map(|(key, value)| json!({"key":key,"value":value}))
                    .collect())
            }
        }));
    }
    let plan = node(
        "TraceTopKExec",
        scans,
        Arc::new(move |rows| {
            async move {
                let mut top = BTreeMap::new();
                for row in rows {
                    let key = row["key"]
                        .as_str()
                        .context("missing complete order key")?
                        .to_owned();
                    top.insert(key, row);
                    if top.len() > limit {
                        top.pop_last();
                    }
                }
                Ok(top.into_values().collect())
            }
            .boxed()
        }),
    );
    let (page, explain) = execute(plan).await?;
    let mut out = BTreeMap::new();
    for row in page {
        out.insert(
            row["key"].as_str().context("missing order key")?.into(),
            row["value"].clone(),
        );
    }
    Ok((out, explain))
}
pub(super) async fn ordered(
    g: &Gateway,
    r: &Reader,
    id: i64,
    low: &str,
    filter: &RunFilter,
    limit: usize,
    exhaustive: bool,
) -> Result<BTreeMap<String, Value>> {
    use datafusion::{
        common::ScalarValue,
        prelude::{col, lit},
    };
    let cut = g.pin(Some(id)).await?;
    let ctx = g.context(&cut).await?;
    let mut df = ctx.table("runs").await?;
    let native = !exhaustive
        && df
            .schema()
            .as_arrow()
            .field_with_name("start_order_key")
            .is_ok();
    let grant = r.grants.get(&g.catalog.1.name()).context("access denied")?;
    if !grant.hidden_runs.is_empty() {
        df = df.filter(
            col("run_id").in_list(grant.hidden_runs.iter().cloned().map(lit).collect(), true),
        )?;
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
    let public = [
        "tenant_id",
        "project_id",
        "source_ns",
        "trace_id",
        "run_id",
        "start_time",
        "status",
    ];
    if native {
        df = df
            .filter(col("start_order_key").gt_eq(lit(lower)))?
            .sort(vec![col("start_order_key").sort(true, false)])?
            .limit(0, Some(limit))?;
    }
    let batches = df.select_columns(&public)?.collect().await?;
    let rows = crate::rows(&batches)?;
    Ok(ordering::list_entries(&g.catalog.1, &rows)?
        .into_iter()
        .filter(|(key, _)| key.as_str() >= low)
        .take(limit)
        .collect())
}
