//! Directed causal links can join different traces, namespaces and projects.
//! The asserting project's release owns the edge. The destination's release
//! determines whether its public run or attempt is already present.
use super::adjacency::{Direction, Request, Selection};
use super::*;
use datafusion::{
    physical_plan::{display::DisplayableExecutionPlan, execute_stream},
    prelude::{Expr, col, lit},
};
use futures::TryStreamExt;
use std::collections::BTreeSet;
use trajectory_trace::ordering::endpoint_key;

#[derive(Serialize, Deserialize)]
struct Cursor {
    selection: Selection,
    policy: String,
    cuts: BTreeMap<String, i64>,
    after: String,
}

#[derive(Clone, PartialEq, Eq, PartialOrd, Ord, Serialize)]
struct Endpoint {
    scope: String,
    source_ns: String,
    trace_id: String,
    run_id: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    attempt_id: Option<String>,
}

impl Endpoint {
    fn from_row(owner: &str, row: &Value, target: bool) -> Result<Self> {
        let (scope, ns, trace, run, attempt) = if target {
            (
                string(row, "to_scope")?,
                "to_source_ns",
                "to_trace_id",
                "to_run_id",
                "to_attempt_id",
            )
        } else {
            (owner, "source_ns", "trace_id", "run_id", "from_attempt_id")
        };
        Ok(Self {
            scope: scope.into(),
            source_ns: string(row, ns)?.into(),
            trace_id: string(row, trace)?.into(),
            run_id: string(row, run)?.into(),
            attempt_id: row[attempt].as_str().map(str::to_owned),
        })
    }
}

fn permitted(column: &str, hidden: &BTreeSet<String>) -> Expr {
    if hidden.is_empty() {
        lit(true)
    } else {
        col(column).in_list(hidden.iter().cloned().map(lit).collect(), true)
    }
}

async fn cut_vector(
    server: &Server,
    reader: &Reader,
    req: &Request,
) -> Result<BTreeMap<String, i64>> {
    let primary = &req.selection.scope;
    if !req.cuts.is_empty() {
        ensure!(
            req.cuts.contains_key(primary),
            "missing endpoint project cut"
        );
        for (name, cut) in &req.cuts {
            let g = server.project(reader, name)?;
            if *cut != 0 {
                g.pin(Some(*cut)).await?;
            }
        }
        ensure!(
            req.release.is_none_or(|id| id == req.cuts[primary]),
            "endpoint release disagrees with cuts"
        );
        return Ok(req.cuts.clone());
    }
    let mut cuts = BTreeMap::new();
    for name in reader
        .grants
        .keys()
        .filter(|n| server.projects.contains_key(*n))
    {
        let g = server.project(reader, name)?;
        let id = if name == primary
            && let Some(id) = req.release
        {
            g.pin(Some(id)).await?.id
        } else {
            // Zero freezes a project that has never published a sealed release.
            sqlx::query_scalar("SELECT current_id FROM release_head")
                .fetch_one(&g.catalog.0)
                .await?
        };
        cuts.insert(name.clone(), id);
    }
    Ok(cuts)
}

/// Resolve only the destinations in the authorized page. Group predicates so
/// all runs (or attempts) in one project use the same pinned Lance scan.
async fn present(
    server: &Server,
    reader: &Reader,
    cuts: &BTreeMap<String, i64>,
    targets: &BTreeSet<Endpoint>,
) -> Result<BTreeSet<Endpoint>> {
    let mut groups: BTreeMap<(&str, bool), Vec<&Endpoint>> = BTreeMap::new();
    for target in targets {
        if cuts[&target.scope] != 0 {
            groups
                .entry((&target.scope, target.attempt_id.is_some()))
                .or_default()
                .push(target);
        }
    }
    let mut found = BTreeSet::new();
    for ((scope, attempt), endpoints) in groups {
        let g = server.project(reader, scope)?;
        let ctx = g.context(&g.pin(Some(cuts[scope])).await?).await?;
        let (table, fields): (_, &[_]) = if attempt {
            (
                "trace_edges",
                &["source_ns", "trace_id", "run_id", "from_id"],
            )
        } else {
            ("runs", &["source_ns", "trace_id", "run_id"])
        };
        let mut predicate = lit(false);
        for e in endpoints {
            let mut matches = col("source_ns")
                .eq(lit(e.source_ns.clone()))
                .and(col("trace_id").eq(lit(e.trace_id.clone())))
                .and(col("run_id").eq(lit(e.run_id.clone())));
            if let Some(id) = &e.attempt_id {
                matches = matches.and(col("from_id").eq(lit(id.clone())));
            }
            predicate = predicate.or(matches);
        }
        let mut df = ctx.table(table).await?.filter(predicate)?;
        if attempt {
            df = df.filter(col("kind").eq(lit("attempt_of")))?;
        }
        for row in rows(&df.select_columns(fields)?.collect().await?)? {
            found.insert(Endpoint {
                scope: scope.into(),
                source_ns: string(&row, "source_ns")?.into(),
                trace_id: string(&row, "trace_id")?.into(),
                run_id: string(&row, "run_id")?.into(),
                attempt_id: row["from_id"].as_str().map(str::to_owned),
            });
        }
    }
    Ok(found)
}

pub(super) async fn query(
    server: &Server,
    reader: &Reader,
    req: Request,
    size: usize,
) -> Result<Value> {
    let s = &req.selection;
    let (cuts, after) = if let Some(token) = &req.cursor {
        let saved: Cursor = handles::open(&server.key, "trace-links-v1", token)?;
        ensure!(
            saved.selection == *s
                && saved.policy == reader.policy
                && (req.cuts.is_empty() || req.cuts == saved.cuts)
                && req.release.is_none_or(|id| id == saved.cuts[&s.scope]),
            "link cursor no longer valid"
        );
        (saved.cuts, Some(saved.after))
    } else {
        (cut_vector(server, reader, &req).await?, None)
    };
    let outgoing = matches!(s.direction, Direction::Outgoing);
    let (start, neighbor) = if outgoing {
        ("from_key", "to_key")
    } else {
        ("to_key", "from_key")
    };
    let key = endpoint_key(
        &s.scope,
        &s.source_ns,
        &s.trace_id,
        &s.run_id,
        s.attempt_id.as_deref(),
    );
    let kind = serde_json::to_value(s.kind)?;
    let mut candidates = BTreeMap::new();
    let mut plans = Vec::new();
    for (owner, id) in &cuts {
        if *id == 0
            || (outgoing && owner != &s.scope)
            || reader.grants[&s.scope].hidden_runs.contains(&s.run_id)
        {
            continue;
        }
        let g = server.project(reader, owner)?;
        let ctx = g.context(&g.pin(Some(*id)).await?).await?;
        let mut df = ctx.table("trace_edges").await?;
        // Historical edge tables recorded only same-trace structural edges.
        if df.schema().as_arrow().field_with_name(start).is_err() {
            continue;
        }
        df = df
            .filter(col(start).eq(lit(key.clone())))?
            .filter(col("kind").eq(lit(kind.as_str().context("invalid link kind")?.to_owned())))?
            .filter(permitted("run_id", &reader.grants[owner].hidden_runs))?;
        if outgoing {
            let targets = cuts.keys().map(|scope| {
                col("to_scope")
                    .eq(lit(scope.clone()))
                    .and(permitted("to_run_id", &reader.grants[scope].hidden_runs))
            });
            df = df.filter(
                targets
                    .reduce(Expr::or)
                    .context("empty authorized scopes")?,
            )?;
        }
        if let Some(low) = &after {
            df = df.filter(col(neighbor).gt(lit(low.clone())))?;
        }
        let df = df
            .sort(vec![col(neighbor).sort(true, false)])?
            .limit(0, Some(size + 1))?;
        let plan = df.create_physical_plan().await?;
        let batches = execute_stream(plan.clone(), Arc::new(df.task_ctx()))?
            .try_collect::<Vec<_>>()
            .await?;
        if req.explain {
            ensure!(reader.grants[owner].manage, "plan access denied");
            plans.push(
                DisplayableExecutionPlan::with_metrics(plan.as_ref())
                    .indent(false)
                    .to_string(),
            );
        }
        for row in rows(&batches)? {
            let from = Endpoint::from_row(owner, &row, false)?;
            let to = Endpoint::from_row(owner, &row, true)?;
            candidates.insert(string(&row, neighbor)?.to_owned(), (from, to, row));
        }
    }
    let more = candidates.len() > size;
    let page: Vec<_> = candidates.into_iter().take(size).collect();
    let targets = page.iter().map(|(_, (_, to, _))| to.clone()).collect();
    let found = present(server, reader, &cuts, &targets).await?;
    let last = page.last().map(|(key, _)| key.clone());
    let hits: Vec<_> = page.into_iter().map(|(_,(from,to,row))| json!({
        "from":from, "to":to, "kind":kind, "target_state":if found.contains(&to) {"resolved"} else {"unresolved"},
        "event_id":row["event_id"], "revision":row["revision"], "incarnation":row["incarnation"],
        "partition":row["partition"], "batch_seq":row["batch_seq"], "ordinal":row["ordinal"]
    })).collect();
    let primary = cuts[&s.scope];
    let mut result = json!({"release":primary, "cuts":cuts, "rows":hits, "next_cursor":null});
    if more {
        result["next_cursor"] = json!(handles::sign(
            &server.key,
            "trace-links-v1",
            &Cursor {
                selection: req.selection,
                policy: reader.policy.clone(),
                cuts,
                after: last.context("empty link page")?
            }
        )?);
    }
    if req.explain {
        result["plan"] = json!(plans.join("\n"));
    }
    Ok(result)
}
