//! Physical plan nodes for the fixed, authorized investigation query shapes.
use super::{Gateway, Reader, RunFilter};
use anyhow::{Context, Result};
use arrow_array::{Array, RecordBatch, StringArray};
use datafusion::{
    arrow::datatypes::{DataType, Field, Schema},
    common::{DataFusionError, Result as DfResult},
    execution::TaskContext,
    physical_plan::{
        DisplayAs, DisplayFormatType, ExecutionPlan, PlanProperties, SendableRecordBatchStream,
        collect, display::DisplayableExecutionPlan, empty::EmptyExec,
        stream::RecordBatchStreamAdapter,
    },
};
use datafusion::{dataframe::DataFrame, prelude::SessionContext};
use futures::{FutureExt, TryStreamExt, future::BoxFuture};
use serde_json::{Value, json};
use std::{collections::BTreeMap, fmt, sync::Arc};
use trajectory_trace::ordering;

type Plan = Arc<dyn ExecutionPlan>;
type Evaluation = Arc<dyn Fn(Vec<Value>) -> BoxFuture<'static, Result<Vec<Value>>> + Send + Sync>;
struct Node {
    name: &'static str,
    inputs: Vec<Plan>,
    eval: Evaluation,
    decode: fn(&[RecordBatch]) -> Result<Vec<Value>>,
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
            decode: self.decode,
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
        let decode = self.decode;
        let children = self.inputs.clone();
        let future = async move {
            let mut rows = vec![];
            for child in children {
                rows.extend(
                    decode(&collect(child, context.clone()).await?)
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
fn node(
    name: &'static str,
    inputs: Vec<Plan>,
    decode: fn(&[RecordBatch]) -> Result<Vec<Value>>,
    eval: Evaluation,
) -> Plan {
    let schema = Arc::new(Schema::new(vec![Field::new(
        "evidence",
        DataType::Utf8,
        false,
    )]));
    Arc::new(Node {
        name,
        inputs,
        decode,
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
pub(super) async fn visible(
    frame: DataFrame,
    select: impl Fn(Vec<Value>) -> Result<Vec<Value>> + Send + Sync + 'static,
) -> Result<Plan> {
    Ok(node(
        "VisibleRunScanExec",
        vec![frame.create_physical_plan().await?],
        crate::rows,
        Arc::new(move |rows| futures::future::ready(select(rows)).boxed()),
    ))
}
pub(super) fn exists<F>(scan: Plan, join: F) -> Plan
where
    F: Fn(Vec<Value>) -> Result<Value> + Send + Sync + 'static,
{
    node(
        "ScopedExistsSemiJoinExec",
        vec![scan],
        unpack,
        Arc::new(move |rows| futures::future::ready(join(rows).map(|v| vec![v])).boxed()),
    )
}
pub(super) async fn execute(plan: Plan, explain: bool) -> Result<(Vec<Value>, String)> {
    let batches = collect(plan.clone(), SessionContext::new().task_ctx()).await?;
    if super::super::run_search::measuring() {
        super::super::run_search::report_scan(plan.as_ref(), None, plan.name());
    }
    let description = if explain {
        DisplayableExecutionPlan::with_metrics(plan.as_ref())
            .indent(false)
            .to_string()
    } else {
        plan.name().to_owned()
    };
    Ok((unpack(&batches)?, description))
}

pub(super) async fn topk(
    server: &super::Server,
    reader: &Reader,
    cuts: &BTreeMap<String, i64>,
    low: &str,
    filter: &RunFilter,
    order: ordering::RunOrder,
    limit: usize,
) -> Result<(BTreeMap<String, Value>, String)> {
    let mut scans = vec![];
    for (scope, id) in cuts {
        let gateway = server.project(reader, scope)?;
        let frame = ordered_query(gateway, reader, *id, low, filter, order, limit, false).await?;
        let project = gateway.catalog.1.clone();
        let low = low.to_owned();
        scans.push(
            visible(frame, move |rows| {
                Ok(ordering::ordered_entries(&project, &rows, order)?
                    .into_iter()
                    .filter(|(key, _)| key >= &low)
                    .take(limit)
                    .map(|(key, value)| json!({"key":key,"value":value}))
                    .collect())
            })
            .await?,
        );
    }
    let plan = node(
        "TraceTopKExec",
        scans,
        unpack,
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
    let authorized_plan = cuts.keys().all(|scope| reader.grants[scope].manage);
    let (page, explain) = execute(plan, authorized_plan).await?;
    let mut out = BTreeMap::new();
    for row in page {
        out.insert(
            row["key"].as_str().context("missing order key")?.into(),
            row["value"].clone(),
        );
    }
    Ok((out, explain))
}
async fn ordered_query(
    g: &Gateway,
    r: &Reader,
    id: i64,
    low: &str,
    filter: &RunFilter,
    order: ordering::RunOrder,
    limit: usize,
    exhaustive: bool,
) -> Result<DataFrame> {
    let cut = g.pin(Some(id)).await?;
    let ctx = g.context(&cut).await?;
    let grant = r.grants.get(&g.catalog.1.name()).context("access denied")?;
    let eligible =
        super::super::run_search::eligible_runs(&g.catalog.1.project, &grant.hidden_runs);
    let df = if order == ordering::RunOrder::Newest {
        super::super::run_search::ordered_frame(
            &ctx, filter, eligible, low, limit, exhaustive, true,
        )
        .await?
    } else {
        let runs = ctx.table("runs").await?.filter(eligible)?;
        super::super::run_search::alternate_order_frame(
            runs,
            order,
            filter,
            &Default::default(),
            low,
            limit,
            exhaustive,
        )?
    };
    let public = [
        "tenant_id",
        "project_id",
        "source_ns",
        "trace_id",
        "run_id",
        "start_time",
        "status",
    ];
    Ok(df.select_columns(&public)?)
}

pub(super) async fn ordered(
    g: &Gateway,
    r: &Reader,
    id: i64,
    low: &str,
    filter: &RunFilter,
    order: ordering::RunOrder,
    limit: usize,
    exhaustive: bool,
) -> Result<BTreeMap<String, Value>> {
    let df = ordered_query(g, r, id, low, filter, order, limit, exhaustive).await?;
    let batches = super::super::run_search::execute(df, id, "http_list")
        .await?
        .try_collect::<Vec<_>>()
        .await?;
    let rows = crate::rows(&batches)?;
    Ok(ordering::ordered_entries(&g.catalog.1, &rows, order)?
        .into_iter()
        .filter(|(key, _)| key.as_str() >= low)
        .take(limit)
        .collect())
}
