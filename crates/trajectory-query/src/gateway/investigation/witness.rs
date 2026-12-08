use super::{Reader, Server, cut, string};
use anyhow::{Result, ensure};
use futures::TryStreamExt;
use serde::Deserialize;
use serde_json::{Value, json};
use std::collections::{BTreeMap, BTreeSet};

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Clause {
    scope: Membership,
    predicates: Vec<Predicate>,
}
#[derive(Clone, Copy, Deserialize)]
#[serde(rename_all = "lowercase")]
enum Membership {
    #[serde(rename = "self")]
    This,
    Root,
    Trace,
    Thread,
}
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Predicate {
    field: String,
    eq: Value,
}
#[derive(Clone, Copy, Deserialize, PartialEq)]
#[serde(rename_all = "lowercase")]
enum Entity {
    Run,
    Trace,
    Thread,
}

#[derive(Clone, Ord, PartialOrd, Eq, PartialEq, serde::Serialize)]
struct Id<'a> {
    source_ns: &'a str,
    trace_id: &'a str,
    run_id: &'a str,
}
struct Member<'a> {
    id: Id<'a>,
    thread: Option<&'a str>,
    root: bool,
    row: &'a Value,
    document: Value,
}
impl Member<'_> {
    fn matches(&self, p: &Predicate) -> bool {
        match p.field.strip_prefix("document.") {
            Some(path) => self.document.get(path).is_some_and(|v| v == &p.eq),
            None => self.row.get(&p.field).is_some_and(|v| v == &p.eq),
        }
    }
    fn group(&self, kind: Entity) -> Option<Vec<&str>> {
        Some(match kind {
            Entity::Run => vec![self.id.source_ns, self.id.trace_id, self.id.run_id],
            Entity::Trace => vec![self.id.source_ns, self.id.trace_id],
            Entity::Thread => vec![self.thread?],
        })
    }
}
pub(super) async fn query(s: &Server, r: &Reader, v: &Value) -> Result<Value> {
    let scope = string(v, "scope")?;
    let g = s.project(r, scope)?;
    let release = cut(g, v).await?;
    let clauses: Vec<Clause> = serde_json::from_value(v["clauses"].clone())?;
    let entity: Entity = serde_json::from_value(v["entity"].clone())?;
    ensure!(
        !clauses.is_empty() && clauses.len() <= 1024,
        "expected 1..1024 existential clauses"
    );
    for c in &clauses {
        ensure!(!c.predicates.is_empty(), "empty predicate clause");
        ensure!(
            entity == Entity::Run || !matches!(c.scope, Membership::This),
            "self requires a run entity"
        );
        for p in &c.predicates {
            if let Some(key) = p.field.strip_prefix("document.") {
                ensure!(
                    r.grants[scope].paths.contains(&vec![key.to_string()]),
                    "field access denied"
                );
                ensure!(
                    p.eq.is_string() || p.eq.is_number() || p.eq.is_boolean(),
                    "expected scalar value"
                );
            } else {
                ensure!(
                    match p.field.as_str() {
                        "status" | "run_id" | "trace_id" | "source_ns" => p.eq.is_string(),
                        "failed_attempts" | "revision" => p.eq.is_i64(),
                        _ => false,
                    },
                    "unknown or mistyped predicate"
                );
            }
        }
    }
    if super::operators::enabled(v["physical"].as_bool()) {
        let scope = scope.to_owned();
        let id = release.id;
        let grant = &r.grants[&scope];
        let ctx = g.context(&release).await?;
        let mut frame = ctx.table("runs").await?;
        if !grant.hidden_runs.is_empty() {
            use datafusion::prelude::{col, lit};
            frame = frame.filter(
                col("run_id").in_list(grant.hidden_runs.iter().cloned().map(lit).collect(), true),
            )?;
        }
        let mut columns = BTreeSet::from(["source_ns", "trace_id", "run_id", "parent_run_id"]);
        if matches!(entity, Entity::Thread)
            || clauses
                .iter()
                .any(|c| matches!(c.scope, Membership::Thread))
        {
            columns.insert("thread_id");
        }
        for predicate in clauses.iter().flat_map(|c| &c.predicates) {
            columns.insert(if predicate.field.starts_with("document.") {
                "document"
            } else {
                &predicate.field
            });
        }
        // Older projections can lack optional fields. Their predicates observe absence.
        columns.retain(|field| frame.schema().as_arrow().field_with_name(field).is_ok());
        let frame = frame.select_columns(&columns.into_iter().collect::<Vec<_>>())?;
        let scan = super::operators::visible(frame, Ok).await?;
        let reader = r.clone();
        let join = super::operators::exists(scan, move |rows| {
            evaluate(&reader, &scope, id, &clauses, entity, &rows)
        });
        let (mut rows, plan) = super::operators::execute(join, grant.manage).await?;
        let mut result = rows.remove(0);
        result["physical_plan"] = Value::String(plan);
        return Ok(result);
    }
    let frame = g
        .context(&release)
        .await?
        .sql("SELECT * FROM runs ORDER BY source_ns,trace_id,run_id")
        .await?;
    let batches = super::super::run_search::execute(frame, release.id, "http_witness")
        .await?
        .try_collect::<Vec<_>>()
        .await?;
    let rows = crate::rows(&batches)?;
    evaluate(r, scope, release.id, &clauses, entity, &rows)
}
fn evaluate(
    r: &Reader,
    scope: &str,
    id: i64,
    clauses: &[Clause],
    entity: Entity,
    rows: &[Value],
) -> Result<Value> {
    let mut members = Vec::new();
    for row in rows {
        if !r.visible(scope, &row["run_id"]) {
            continue;
        }
        let document = crate::search::document::object_fields(row["document"].as_str(), |key| {
            r.grants[scope].paths.contains(&vec![key.to_owned()])
        });
        members.push(Member {
            id: Id {
                source_ns: string(row, "source_ns")?,
                trace_id: string(row, "trace_id")?,
                run_id: string(row, "run_id")?,
            },
            thread: row["thread_id"].as_str(),
            root: row["parent_run_id"].is_null(),
            row,
            document,
        });
    }
    // Compute membership once. Clause vectors have no machine-word boundary.
    let mut entities = BTreeMap::<Vec<&str>, Vec<usize>>::new();
    for (i, m) in members.iter().enumerate() {
        if let Some(group) = m.group(entity) {
            entities.entry(group).or_default().push(i);
        }
    }
    let mut selected: BTreeMap<_, Vec<&Id>> =
        entities.keys().map(|k| (k.clone(), Vec::new())).collect();
    for c in clauses {
        let match_kind = match c.scope {
            Membership::This => Entity::Run,
            Membership::Root | Membership::Trace => Entity::Trace,
            Membership::Thread => Entity::Thread,
        };
        let mut first = BTreeMap::new();
        for m in &members {
            if (!matches!(c.scope, Membership::Root) || m.root)
                && c.predicates.iter().all(|p| m.matches(p))
                && let Some(key) = m.group(match_kind)
            {
                first
                    .entry(key)
                    .and_modify(|w| *w = std::cmp::min(*w, &m.id))
                    .or_insert(&m.id);
            }
        }
        selected.retain(|key, witnesses| {
            let witness = entities[key]
                .iter()
                .filter_map(|&i| members[i].group(match_kind))
                .collect::<BTreeSet<_>>()
                .into_iter()
                .filter_map(|k| first.get(&k).copied())
                .min();
            if let Some(w) = witness {
                witnesses.push(w);
                true
            } else {
                false
            }
        });
    }
    let result: Vec<_> = selected
        .into_iter()
        .map(|(key, witnesses)| json!({"id":key,"witnesses":witnesses}))
        .collect();
    let data_bytes = rows.iter().map(|row| row.to_string().len()).sum::<usize>();
    Ok(
        json!({"scope":scope,"release":id,"entities":result,"scanned_rows":rows.len(),"visible_rows":members.len(),"input_bytes":data_bytes}),
    )
}
