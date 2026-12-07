//! Q05–Q07 share a retained, authorized population for positive and negative predicates.
use super::*;
use crate::search::document::Predicate;
use datafusion::physical_plan::{display::DisplayableExecutionPlan, execute_stream};
use futures::TryStreamExt;
use lance::dataset::builder::DatasetBuilder;
use lance::index::DatasetIndexExt;
use lance_index::scalar::trigram_json::TrigramQuery;

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Request {
    scope: String,
    release: Option<i64>,
    predicate: Predicate,
    #[serde(default)]
    negate: bool,
    #[serde(default)]
    exhaustive: bool,
    #[serde(default)]
    explain: bool,
}

pub(super) async fn query(server: &Server, reader: &Reader, value: Value) -> Result<Value> {
    let req: Request = serde_json::from_value(value)?;
    let gateway = server.project(reader, &req.scope)?;
    ensure!(
        !req.explain || reader.grants[&req.scope].manage,
        "plan access denied"
    );
    let release = gateway.pin(req.release).await?;
    let predicate = req.predicate.prepare(&reader.grants[&req.scope].paths)?;
    let ctx = gateway.context(&release).await?;
    let projection = if release.id < 0 || release.tables.contains_key(trajectory_model::LATENCY) {
        "document"
    } else {
        "CAST(NULL AS VARCHAR) AS document"
    };
    let sql = format!(
        "SELECT source_ns,trace_id,run_id,{projection} FROM runs ORDER BY run_id,source_ns,trace_id"
    );
    let mut frame = ctx.sql(&sql).await?;
    let mut indexed = None;
    if !req.exhaustive
        && !req.negate
        && release.id >= 0
        && projection == "document"
        && trajectory_model::setting("TRAJECTORY_LEXICAL_SIDECAR", "off") == "on"
        && let Some((path, literal)) = predicate.candidate()
    {
        let budget = trajectory_model::setting("TRAJECTORY_SIDECAR_GRANT", "16777216").parse()?;
        let query = match literal {
            Some(text) => TrigramQuery::new(path, text.to_owned(), budget, 262144),
            None => TrigramQuery::path_exists(path, budget, 262144),
        };
        frame = frame.filter(query.filter("document"))?;
        indexed = Some(query);
    }
    let plan = frame.create_physical_plan().await?;
    let mut stream = execute_stream(plan.clone(), Arc::new(frame.task_ctx()))?;
    let mut hits = Vec::new();
    while let Some(batch) = stream.try_next().await? {
        for row in rows(&[batch])? {
            if !reader.visible(&req.scope, &row["run_id"]) {
                continue;
            }
            let (matched, paths) = predicate.evaluate(row["document"].as_str());
            if matched == Some(!req.negate) {
                let mut id = json!({"scope":req.scope,"source_ns":row["source_ns"],"trace_id":row["trace_id"],"run_id":row["run_id"]});
                if !paths.is_empty() {
                    id["paths"] = json!(paths);
                }
                hits.push(id);
            }
        }
    }
    let mut reply = json!({"release":release.id,"ids":hits,"analyzer":"whitespace-case-sensitive-v1","execution":"exact"});
    if req.explain {
        reply["plan"] = json!(
            DisplayableExecutionPlan::with_metrics(plan.as_ref())
                .indent(false)
                .to_string()
        );
    }
    if let Some(query) = indexed {
        let io = query.metrics().await;
        if io.segments_used > 0 {
            reply["execution"] = json!("lance_index_and_residual");
        }
        if req.explain {
            reply["index_io"] = json!(io);
            let table = &release.tables["runs"];
            let ds = DatasetBuilder::from_uri(&table.uri)
                .with_version(table.version)
                .with_storage_options(gateway.storage.options())
                .load()
                .await?;
            if ds
                .load_indices()
                .await?
                .iter()
                .any(|i| i.name == "document_trigram_json")
            {
                reply["coverage"] =
                    serde_json::from_str(&ds.index_statistics("document_trigram_json").await?)?;
            }
        }
    }
    Ok(reply)
}
