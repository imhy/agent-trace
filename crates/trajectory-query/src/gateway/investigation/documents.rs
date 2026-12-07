//! Q05–Q07 share a retained, authorized population for positive and negative predicates.
use super::*;
use crate::search::document::Predicate;
use futures::TryStreamExt;

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Request {
    scope: String,
    release: Option<i64>,
    predicate: Predicate,
    #[serde(default)]
    negate: bool,
    // The portable reader always performs exact verification.
    #[serde(default, rename = "exhaustive")]
    _exhaustive: bool,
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
    let frame = ctx.sql(&sql).await?;
    let mut stream = frame.clone().execute_stream().await?;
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
        let frames = frame.explain(false, true)?.collect().await?;
        reply["plan"] = json!(rows(&frames)?);
    }
    Ok(reply)
}
