use super::{List, Reader, Server, cut, pinned_rows, string};
use anyhow::{Result, ensure};
use datafusion::common::ScalarValue;
use serde_json::{Value, json};
use std::collections::{BTreeMap, BTreeSet};
use trajectory_trace::directory;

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
    let cut = cut(g, v).await?;
    let begin = crate::nanos(string(v, "start")?.parse()?)?;
    let end = crate::nanos(string(v, "end")?.parse()?)?;
    ensure!(begin < end, "empty time range");
    let mut rows = Vec::new();
    if cut.index_base.is_some() {
        let mut low = format!("{}~", directory::newest_first(end));
        let high = format!("{}~", directory::newest_first(begin));
        loop {
            let hits = directory::scan(
                &g.catalog,
                g.objects.as_ref(),
                &cut,
                directory::FAILURES,
                &low,
                &high,
                20,
            )
            .await?;
            let n = hits.len();
            for (key, row) in hits {
                low = key + "\0";
                if r.visible(scope, &row["run_id"]) {
                    rows.push(row);
                    if rows.len() == 20 {
                        break;
                    }
                }
            }
            if n < 20 || rows.len() == 20 {
                break;
            }
        }
    } else {
        let timestamp = |ns| ScalarValue::TimestampNanosecond(Some(ns), Some("UTC".into()));
        let hits=pinned_rows(g,&cut,"SELECT run_id,start_time FROM runs WHERE status='error' AND start_time >= $1 AND start_time < $2 ORDER BY start_time DESC,run_id,source_ns,trace_id",vec![timestamp(begin),timestamp(end)]).await?;
        rows.extend(
            hits.into_iter()
                .filter(|row| r.visible(scope, &row["run_id"]))
                .take(20),
        );
    }
    Ok(json!({"release":cut.id,"rows":rows}))
}
