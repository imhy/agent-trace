//! Read complete turn summaries for unrestricted thread headers at a sealed cut.
use super::*;
use datafusion::prelude::{col, lit};

#[derive(Deserialize)]
struct TurnRow {
    thread_id: String,
    source_ns: String,
    turn_id: String,
    start_time: Option<DateTime<Utc>>,
    duration_ns: Option<i64>,
    run_count: usize,
    errors: usize,
    member_statuses: BTreeSet<String>,
    root_statuses: BTreeSet<String>,
    #[serde(flatten)]
    usage: stats::Usage,
}

fn header<'a>(turns: impl Iterator<Item = &'a TurnRow>) -> Result<Value> {
    let mut summary = Summary::default();
    let mut runs = 0;
    let mut errors = 0;
    let mut first = None;
    let mut last = None;
    for turn in turns {
        summary.add_group(turn.errors > 0, turn.duration_ns, &turn.usage)?;
        runs += turn.run_count;
        errors += turn.errors;
        let key = json!({"source_ns":turn.source_ns, "turn_id":turn.turn_id, "start_time":turn.start_time});
        first.get_or_insert_with(|| key.clone());
        last = Some(key);
    }
    Ok(finish_header(summary, runs, errors, first, last))
}

pub(super) async fn headers(
    g: &Gateway,
    at: &Release,
    req: &Selection,
    op: &str,
) -> Result<Vec<(Value, Value)>> {
    let ctx = g.context(at).await?;
    let mut table = ctx.table(trajectory_model::TURN_SUMMARIES).await?;
    if let Some(id) = &req.thread_id {
        table = table.filter(col("thread_id").eq(lit(id.clone())))?;
    }
    let mut threads = BTreeMap::new();
    for row in rows(&table.collect().await?)? {
        let turn: TurnRow = serde_json::from_value(row)?;
        threads
            .entry(turn.thread_id.clone())
            .or_insert_with(Vec::new)
            .push(turn);
    }
    let mut found = Vec::new();
    for (id, mut turns) in threads {
        turns.sort_by(|a, b| {
            (
                a.start_time.is_none(),
                a.start_time,
                &a.source_ns,
                &a.turn_id,
            )
                .cmp(&(
                    b.start_time.is_none(),
                    b.start_time,
                    &b.source_ns,
                    &b.turn_id,
                ))
        });
        let eligible: Vec<_> = turns
            .iter()
            .filter(|t| req.includes(t.start_time))
            .collect();
        if (eligible.is_empty() && op != "thread-stats")
            || eligible.len() < req.min_turns.unwrap_or(0)
            || eligible.iter().map(|t| t.errors).sum::<usize>() < req.min_errors.unwrap_or(0)
            || req
                .member_status
                .as_ref()
                .is_some_and(|s| !eligible.iter().any(|t| t.member_statuses.contains(s)))
            || req
                .root_status
                .as_ref()
                .is_some_and(|s| !eligible.iter().any(|t| t.root_statuses.contains(s)))
        {
            continue;
        }
        let latest = eligible.iter().filter_map(|t| t.start_time).max();
        let item = json!({"thread_id":id, "lifetime":header(turns.iter())?,
                          "window":header(eligible.into_iter())?});
        found.push((Reverse(latest), id, item));
    }
    found.sort_by(|a, b| (&a.0, &a.1).cmp(&(&b.0, &b.1)));
    Ok(found
        .into_iter()
        .map(|(Reverse(latest), id, item)| (json!([latest, id]), item))
        .collect())
}
