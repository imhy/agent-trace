//! Q08 uses explicit run membership and delivers only currently visible message content.
use super::{
    analytics_page::{Page, Paging},
    stats::{self, Member, RunId, Summary},
    *,
};
mod materialized;
use chrono::{DateTime, Utc};
use std::{cmp::Reverse, collections::BTreeSet};
use trajectory_model::MessageRef;

#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct Selection {
    scope: String,
    thread_id: Option<String>,
    start: Option<DateTime<Utc>>,
    end: Option<DateTime<Utc>>,
    min_errors: Option<usize>,
    min_turns: Option<usize>,
    member_status: Option<String>,
    root_status: Option<String>,
    feedback_key: Option<String>,
    #[serde(default)]
    content: bool,
    #[serde(default)]
    exhaustive: bool,
}
impl Selection {
    fn includes(&self, time: Option<DateTime<Utc>>) -> bool {
        self.start.is_none_or(|lo| time.is_some_and(|t| t >= lo))
            && self.end.is_none_or(|hi| time.is_some_and(|t| t < hi))
    }
}
#[derive(Deserialize)]
struct Request {
    #[serde(flatten)]
    selection: Selection,
    #[serde(flatten)]
    paging: Paging,
}

type Turn<'a> = ((&'a str, &'a str), Vec<&'a Member>);
fn header(turns: &[Turn], req: &Selection, window: bool) -> Value {
    let mut summary = Summary::default();
    let mut run_count = 0;
    let mut errors = 0;
    let mut first = None;
    let mut last = None;
    for ((source, turn), runs) in turns {
        let (start, duration) = stats::span(runs);
        if window && !req.includes(start) {
            continue;
        }
        summary.add(runs, duration);
        run_count += runs.len();
        errors += runs.iter().filter(|m| m.failed()).count();
        let key = json!({"source_ns":source,"turn_id":turn,"start_time":start});
        first.get_or_insert_with(|| key.clone());
        last = Some(key);
    }
    finish_header(summary, run_count, errors, first, last)
}

fn finish_header(
    summary: Summary,
    run_count: usize,
    errors: usize,
    first: Option<Value>,
    last: Option<Value>,
) -> Value {
    let mut result = summary.finish();
    result["turns"] = result["count"].clone();
    result["turns_with_errors"] = result["errors"].clone();
    result["turn_error_rate"] = result["error_rate"].clone();
    result["error_rate"] = json!({"numerator":errors,"denominator":run_count});
    result["errors"] = json!(errors);
    result["runs"] = json!(run_count);
    result["first_turn"] = json!(first);
    result["last_turn"] = json!(last);
    result
}
struct Messages {
    refs: Vec<MessageRef>,
    document: Option<String>,
}

async fn messages(
    g: &Gateway,
    cut: &Release,
    reader: &Reader,
    req: &Selection,
) -> Result<BTreeMap<RunId, Messages>> {
    let ctx = g.context(cut).await?;
    let table = ctx.table("runs").await?;
    if table
        .schema()
        .as_arrow()
        .field_with_name("messages")
        .is_err()
    {
        return Ok(BTreeMap::new());
    }
    let projection = if req.content {
        "messages,document"
    } else {
        "messages"
    };
    let sql = format!(
        "SELECT source_ns,trace_id,run_id,{projection} FROM runs WHERE thread_id=$1 AND messages IS NOT NULL"
    );
    let mut output = BTreeMap::new();
    for mut row in pinned_rows(g, cut, &sql, vec![ScalarValue::Utf8(req.thread_id.clone())]).await?
    {
        if reader.visible(&req.scope, &row["run_id"]) {
            let id = serde_json::from_value(row.clone())?;
            let refs = serde_json::from_value(row["messages"].take())?;
            let document = row["document"].as_str().map(str::to_owned);
            output.insert(id, Messages { refs, document });
        }
    }
    Ok(output)
}

pub(super) async fn query(s: &Server, r: &Reader, value: Value, op: &str) -> Result<Value> {
    let Request {
        selection: req,
        paging,
    } = serde_json::from_value(value)?;
    let detail = matches!(op, "thread-turns" | "thread-messages");
    ensure!(
        op == "query-threads" || req.thread_id.is_some(),
        "missing thread ID"
    );
    ensure!(
        req.start.zip(req.end).is_none_or(|(s, e)| s < e),
        "invalid thread window"
    );
    ensure!(
        !req.content || op == "thread-messages",
        "content projection requires thread-messages"
    );
    let g = s.project(r, &req.scope)?;
    let page = Page::open(s, r, &req.scope, op, &req, paging).await?;
    let header_metadata = |input: &str| {
        json!({"input": input, "grain": "turn", "policy": r.policy,
        "currency": "reported per currency", "scope": req.scope, "start": req.start, "end": req.end})
    };
    if !detail
        && !req.exhaustive
        && req.feedback_key.is_none()
        && r.grants[&req.scope].hidden_runs.is_empty()
        && page
            .release
            .tables
            .contains_key(trajectory_model::TURN_SUMMARIES)
    {
        let rows = materialized::headers(g, &page.release, &req, op).await?;
        let mut reply = page.finish(&s.key, rows)?;
        reply["population"] = header_metadata(trajectory_model::TURN_SUMMARIES);
        return Ok(reply);
    }
    let mut rows = stats::members(
        g,
        r,
        &req.scope,
        &page.release,
        stats::Population::Runs {
            thread: req.thread_id.as_deref(),
            window: None,
        },
        req.exhaustive,
    )
    .await?;
    if let Some(key) = &req.feedback_key {
        stats::feedback(
            g,
            r,
            &req.scope,
            &page.release,
            key,
            &mut rows,
            req.exhaustive,
        )
        .await?;
    }
    let messages = if op == "thread-messages" {
        messages(g, &page.release, r, &req).await?
    } else {
        BTreeMap::new()
    };
    let mut groups = BTreeMap::<_, BTreeMap<_, Vec<_>>>::new();
    for member in &rows {
        if let Some((thread, source, turn)) = member.turn() {
            groups
                .entry(thread)
                .or_default()
                .entry((source, turn))
                .or_default()
                .push(member);
        }
    }
    let mut headers = Vec::new();
    let mut output = Vec::new();
    for (thread, groups) in groups {
        let mut turns: Vec<Turn> = groups.into_iter().collect();
        turns.sort_by_key(|(key, runs)| {
            let t = stats::span(runs).0;
            (t.is_none(), t, *key)
        });
        let lifetime = header(&turns, &req, false);
        let window = header(&turns, &req, true);
        let eligible: Vec<_> = turns
            .iter()
            .filter(|(_, runs)| req.includes(stats::span(runs).0))
            .collect();
        if (eligible.is_empty() && op != "thread-stats")
            || window["errors"].as_u64().unwrap_or(0) < req.min_errors.unwrap_or(0) as u64
            || eligible.len() < req.min_turns.unwrap_or(0)
            || req.member_status.as_ref().is_some_and(|status| {
                !eligible
                    .iter()
                    .any(|(_, runs)| runs.iter().any(|m| &m.status == status))
            })
            || req.root_status.as_ref().is_some_and(|status| {
                !eligible.iter().any(|(_, runs)| {
                    runs.iter()
                        .any(|m| m.parent_run_id.is_none() && &m.status == status)
                })
            })
        {
            continue;
        }
        if !detail {
            let latest = eligible
                .iter()
                .filter_map(|(_, runs)| stats::span(runs).0)
                .max();
            headers.push((
                Reverse(latest),
                thread,
                json!({"thread_id":thread,"lifetime":lifetime,"window":window}),
            ));
            continue;
        }
        for ((source, turn), runs) in eligible {
            let (time, duration) = stats::span(runs);
            let id = json!([time, source, turn]);
            if op == "thread-turns" {
                let mut summary = Summary::default();
                summary.add(runs, duration);
                let traces = runs.iter().map(|m| &m.id.trace_id).collect::<BTreeSet<_>>();
                output.push((id,json!({"thread_id":thread,"source_ns":source,"turn_id":turn,"start_time":time,"stats":summary.finish(),
                    "traces":traces,"runs":runs.iter().map(|m|&m.id).collect::<Vec<_>>()})));
            } else {
                let mut ordered = runs.clone();
                ordered.sort_by_key(|m| (m.start_time.is_none(), m.start_time, &m.id));
                for m in ordered {
                    if let Some(messages) = messages.get(&m.id) {
                        for (ordinal, msg) in messages.refs.iter().enumerate() {
                            let mut value = json!({"thread_id":thread,"source_ns":source,"turn_id":turn,"run":m.id,"id":msg.id,"ordinal":ordinal,"role":msg.role});
                            if req.content
                                && let Some(path) = &msg.content_path
                                && r.grants[&req.scope].paths.contains(path)
                                && let Some(content) = crate::search::document::string_at(
                                    messages.document.as_deref(),
                                    path,
                                )
                            {
                                value["content"] = json!(content);
                            }
                            output.push((json!([id, m.start_time, m.id, ordinal]), value));
                        }
                    }
                }
            }
        }
    }
    if !detail {
        headers.sort_by_key(|(time, thread, _)| (*time, *thread));
        output = headers
            .into_iter()
            .map(|(Reverse(t), thread, row)| (json!([t, thread]), row))
            .collect();
    }
    let input = if !req.exhaustive
        && (page.release.id < 0
            || page
                .release
                .tables
                .contains_key(trajectory_model::CONTRIBUTIONS))
    {
        trajectory_model::CONTRIBUTIONS
    } else {
        "runs"
    };
    let mut reply = page.finish(&s.key, output)?;
    if !detail {
        reply["population"] = header_metadata(input);
    }
    Ok(reply)
}
