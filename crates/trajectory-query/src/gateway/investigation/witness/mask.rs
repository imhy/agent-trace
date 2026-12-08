//! Reduce visible Arrow batches into clause masks and deterministic witness IDs.
use super::{Clause, Entity, Membership, Predicate};
use crate::gateway::investigation::operators::StreamEvaluation;
use anyhow::{Context, Result};
use arrow_array::{Array, BooleanArray, RecordBatch};
use datafusion::{
    dataframe::DataFrame,
    physical_plan::SendableRecordBatchStream,
    prelude::{Expr, col, lit},
};
use futures::{FutureExt, TryStreamExt};
use serde_json::{Value, json};
use std::{
    collections::{BTreeMap, BTreeSet, HashMap},
    sync::Arc,
};

type Key = Vec<String>;

struct Program {
    scope: String,
    release: i64,
    entity: Entity,
    columns: Vec<usize>,
    document_keys: BTreeSet<String>,
    document_tests: Vec<Vec<Predicate>>,
    by_membership: BTreeMap<Membership, Vec<usize>>,
    requested: Vec<usize>,
}

pub(super) fn compile(
    frame: DataFrame,
    scope: String,
    release: i64,
    entity: Entity,
    clauses: Vec<Clause>,
) -> Result<(DataFrame, StreamEvaluation)> {
    let schema = frame.schema().as_arrow();
    let exists = |name: &str| schema.field_with_name(name).is_ok();
    let mut columns = BTreeSet::from(["source_ns", "trace_id", "run_id", "parent_run_id"]);
    if matches!(entity, Entity::Thread) || clauses.iter().any(|c| c.scope == Membership::Thread) {
        columns.insert("thread_id");
    }
    let mut document_keys = BTreeSet::new();
    let mut document_tests = Vec::new();
    let mut by_membership = BTreeMap::<_, Vec<_>>::new();
    let mut expressions = Vec::new();
    let mut requested = Vec::new();
    let mut distinct = HashMap::new();
    for clause in &clauses {
        if let Some(&slot) = distinct.get(clause) {
            requested.push(slot);
            continue;
        }
        let slot = expressions.len();
        requested.push(slot);
        distinct.insert(clause, slot);
        by_membership.entry(clause.scope).or_default().push(slot);
        let mut scalar = lit(true);
        let mut residual = Vec::new();
        for predicate in &clause.predicates {
            if let Some(key) = predicate.field.strip_prefix("document.") {
                columns.insert("document");
                document_keys.insert(key.to_owned());
                residual.push(Predicate {
                    field: key.to_owned(),
                    eq: predicate.eq.clone(),
                });
            } else {
                columns.insert(predicate.field.as_str());
                let value = match predicate.eq.as_str() {
                    Some(text) => lit(text.to_owned()),
                    None => lit(predicate
                        .eq
                        .as_i64()
                        .context("expected integer predicate")?),
                };
                scalar = scalar.and(if exists(&predicate.field) {
                    col(&predicate.field).eq(value)
                } else {
                    lit(false)
                });
            }
        }
        expressions.push(scalar.alias(format!("__clause_{slot}")));
        document_tests.push(residual);
    }
    let mut projection: Vec<Expr> = columns.into_iter().filter(|c| exists(c)).map(col).collect();
    let columns = (0..projection.len()).collect();
    projection.extend(expressions);
    let frame = frame.select(projection)?;
    let program = Arc::new(Program {
        scope,
        release,
        entity,
        columns,
        document_keys,
        document_tests,
        by_membership,
        requested,
    });
    Ok((
        frame,
        Arc::new(move |stream| program.clone().execute(stream).boxed()),
    ))
}

#[derive(Default)]
struct Winners {
    words: Vec<u64>,
    ids: BTreeMap<usize, Arc<Key>>,
}
impl Winners {
    fn record(&mut self, slot: usize, id: &Arc<Key>) {
        use std::collections::btree_map::Entry;
        let word = slot / 64;
        if self.words.len() <= word {
            self.words.resize(word + 1, 0);
        }
        self.words[word] |= 1u64 << (slot % 64);
        match self.ids.entry(slot) {
            Entry::Vacant(entry) => {
                entry.insert(id.clone());
            }
            Entry::Occupied(mut entry) if id < entry.get() => {
                entry.insert(id.clone());
            }
            _ => {}
        }
    }
}

#[derive(Default)]
struct Groups {
    index: BTreeMap<(Membership, Key), usize>,
    winners: Vec<Winners>,
    entities: BTreeMap<Key, BTreeSet<usize>>,
    rows: usize,
    bytes: usize,
}
impl Program {
    async fn execute(self: Arc<Self>, mut stream: SendableRecordBatchStream) -> Result<Value> {
        let mut groups = Groups::default();
        while let Some(batch) = stream.try_next().await? {
            self.fold(&mut groups, &batch)?;
        }
        let mut required = vec![u64::MAX; self.document_tests.len().div_ceil(64)];
        let tail = self.document_tests.len() % 64;
        if tail != 0 {
            *required.last_mut().expect("nonempty clauses") = (1u64 << tail) - 1;
        }
        let mut entities = Vec::new();
        for (entity, operands) in groups.entities {
            let mut hits = vec![0; required.len()];
            for &group in &operands {
                for (word, add) in hits.iter_mut().zip(&groups.winners[group].words) {
                    *word |= add;
                }
            }
            if hits != required {
                continue;
            }
            let mut chosen = vec![None; self.document_tests.len()];
            for group in operands {
                for (&slot, id) in &groups.winners[group].ids {
                    chosen[slot] = Some(chosen[slot].map_or(id, |old| std::cmp::min(old, id)));
                }
            }
            let witnesses: Vec<_> = self
                .requested
                .iter()
                .map(|&slot| {
                    let id = chosen[slot].expect("covered clause has a witness");
                    json!({"source_ns":id[0], "trace_id":id[1], "run_id":id[2]})
                })
                .collect();
            entities.push(json!({"id":entity, "witnesses":witnesses}));
        }
        Ok(
            json!({"scope":self.scope,"release":self.release,"entities":entities,
                  "scanned_rows":groups.rows,"visible_rows":groups.rows,"input_bytes":groups.bytes}),
        )
    }

    fn fold(&self, groups: &mut Groups, batch: &RecordBatch) -> Result<()> {
        let scalars = batch.columns()[self.columns.len()..]
            .iter()
            .map(|a| {
                a.as_any()
                    .downcast_ref::<BooleanArray>()
                    .context("expected clause predicate bitmap")
            })
            .collect::<Result<Vec<_>>>()?;
        let rows = crate::rows(&[batch.project(&self.columns)?])?;
        groups.rows += rows.len();
        for (i, row) in rows.iter().enumerate() {
            groups.bytes += row.to_string().len();
            let text = |field| super::string(row, field).map(str::to_owned);
            let id = Arc::new(vec![text("source_ns")?, text("trace_id")?, text("run_id")?]);
            let trace = &id[..2];
            let thread = row["thread_id"].as_str();
            let entity = match self.entity {
                Entity::Run => id.to_vec(),
                Entity::Trace => trace.to_vec(),
                Entity::Thread => match thread {
                    Some(t) => vec![t.to_owned()],
                    None => Vec::new(),
                },
            };
            // A run without a thread can still witness a trace clause for a threaded sibling.
            let mut operands = if entity.is_empty() {
                None
            } else {
                Some(groups.entities.entry(entity).or_default())
            };
            let mut document = None;
            for (&scope, slots) in &self.by_membership {
                let key = match scope {
                    Membership::This => id.to_vec(),
                    Membership::Trace | Membership::Root => trace.to_vec(),
                    Membership::Thread => match thread {
                        Some(t) => vec![t.to_owned()],
                        None => continue,
                    },
                };
                let group = *groups.index.entry((scope, key)).or_insert_with(|| {
                    groups.winners.push(Winners::default());
                    groups.winners.len() - 1
                });
                if let Some(ref mut operands) = operands {
                    operands.insert(group);
                }
                if scope == Membership::Root && !row["parent_run_id"].is_null() {
                    continue;
                }
                for &slot in slots {
                    let bits = scalars[slot];
                    if bits.is_null(i) || !bits.value(i) {
                        continue;
                    }
                    let tests = &self.document_tests[slot];
                    if !tests.is_empty() {
                        let object = document.get_or_insert_with(|| {
                            crate::search::document::object_fields(
                                row["document"].as_str(),
                                |key| self.document_keys.contains(key),
                            )
                        });
                        if !tests.iter().all(|p| object.get(&p.field) == Some(&p.eq)) {
                            continue;
                        }
                    }
                    groups.winners[group].record(slot, &id);
                }
            }
        }
        Ok(())
    }
}
