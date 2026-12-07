use super::{List, Reader, RunFilter, Server, cut, string};
use anyhow::{Context, Result, ensure};
use serde_json::{Value, json};
use std::collections::{BTreeMap, BTreeSet};

pub(super) async fn hot(s: &Server, r: &Reader, v: &Value) -> Result<Value> {
    let scope = string(v, "scope")?;
    let cut = cut(s.project(r, scope)?, v).await?;
    let mut seen = BTreeSet::new();
    let mut traces = Vec::new();
    let mut cursor = None;
    loop {
        let page = s
            .list(
                r,
                List {
                    cuts: BTreeMap::from([(scope.to_string(), cut.id)]),
                    size: 128,
                    physical: None,
                    order: Some(super::RunOrder::Newest),
                    filter: None,
                    cursor,
                },
            )
            .await?;
        for row in page["rows"].as_array().unwrap() {
            let id = (
                string(row, "source_ns")?.to_owned(),
                string(row, "trace_id")?.to_owned(),
            );
            if seen.insert(id) {
                traces.push(json!({"source_ns":row["source_ns"],"trace_id":row["trace_id"],"start_time":row["start_time"]}));
                if traces.len() == 50 {
                    break;
                }
            }
        }
        cursor = page["next_cursor"].as_str().map(str::to_owned);
        if cursor.is_none() || traces.len() == 50 {
            break;
        }
    }
    Ok(json!({"release":cut.id,"traces":traces}))
}
pub(super) async fn status(s: &Server, r: &Reader, v: &Value) -> Result<Value> {
    let scope = string(v, "scope")?;
    let g = s.project(r, scope)?;
    let cursor = v["cursor"].as_str().map(str::to_owned);
    let cuts = if cursor.is_none() || !v["release"].is_null() {
        BTreeMap::from([(scope.to_owned(), cut(g, v).await?.id)])
    } else {
        BTreeMap::new()
    };
    let filter = RunFilter {
        status: Some("error".into()),
        start: Some(string(v, "start")?.parse()?),
        end: Some(string(v, "end")?.parse()?),
    };
    let page = s
        .list(
            r,
            List {
                cuts,
                size: 20,
                physical: None,
                order: Some(super::RunOrder::Newest),
                cursor,
                filter: Some(filter),
            },
        )
        .await?;
    ensure!(
        page["cuts"]
            .as_object()
            .is_some_and(|cuts| cuts.len() == 1 && cuts.contains_key(scope)),
        "cursor scope changed"
    );
    let rows: Vec<_> = page["rows"]
        .as_array()
        .context("missing run list")?
        .iter()
        .map(|row| json!({"run_id":row["run_id"],"start_time":row["start_time"]}))
        .collect();
    Ok(json!({"release":page["cuts"][scope],"rows":rows,"next_cursor":page["next_cursor"]}))
}
