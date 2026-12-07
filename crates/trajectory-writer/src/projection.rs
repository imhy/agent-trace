use anyhow::{Context, Result, ensure};
use chrono::{DateTime, Utc};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use std::collections::BTreeMap;
use trajectory_journal::{Receipt, RegisteredBatch};
use trajectory_model::{Event, RunAttributes, Scope};

pub struct Fact {
    source: &'static str,
    pub event: Event,
    position: Receipt,
}
pub(crate) fn identity_key(scope: &Scope, source: &str, trace: &str, event: &str) -> String {
    [scope.tenant.as_str(), &scope.project, source, trace, event]
        .into_iter()
        .map(trajectory_trace::ordering::component)
        .collect()
}

// Equal revisions retain the first position in partition-major replay.
type Rank = (u32, std::cmp::Reverse<(i16, i64, u32)>);

impl Fact {
    fn rank(&self) -> Rank {
        (
            self.event.revision,
            std::cmp::Reverse((
                self.position.partition,
                self.position.batch_seq,
                self.position.ordinal,
            )),
        )
    }
}

/// Look up the current winning revisions in the exact pinned Lance dataset.
/// Only batches whose facts can change a trace need its full predecessor rows.
pub(crate) async fn winning_updates(
    scope: &Scope,
    storage: &trajectory_model::Storage,
    table: &trajectory_catalog::TableVersion,
    incoming: Vec<Fact>,
) -> Result<Vec<Fact>> {
    use datafusion::prelude::{col, lit};
    let mut winners = BTreeMap::<String, Fact>::new();
    for fact in incoming {
        let key = identity_key(
            scope,
            fact.source,
            &fact.event.trace_id,
            &fact.event.event_id,
        );
        if winners
            .get(&key)
            .is_none_or(|prior| fact.rank() > prior.rank())
        {
            winners.insert(key, fact);
        }
    }
    let columns = [
        "identity_key",
        "revision",
        "partition",
        "batch_seq",
        "ordinal",
    ];
    let keys: Vec<_> = winners.keys().cloned().collect();
    for chunk in keys.chunks(512) {
        let expr = col("identity_key").in_list(chunk.iter().cloned().map(lit).collect(), false);
        for row in super::read_rows(storage, table, &columns, Some(expr)).await? {
            let key = row["identity_key"]
                .as_str()
                .context("missing event identity")?;
            let rank: Rank = (
                serde_json::from_value(row["revision"].clone())?,
                std::cmp::Reverse((
                    serde_json::from_value(row["partition"].clone())?,
                    serde_json::from_value(row["batch_seq"].clone())?,
                    serde_json::from_value(row["ordinal"].clone())?,
                )),
            );
            if winners.get(key).is_some_and(|fact| fact.rank() <= rank) {
                winners.remove(key);
            }
        }
    }
    Ok(winners.into_values().collect())
}

fn with_position(mut row: Value, position: &Receipt) -> Value {
    row["incarnation"] = json!(position.incarnation);
    row["partition"] = json!(position.partition);
    row["batch_seq"] = json!(position.batch_seq);
    row["ordinal"] = json!(position.ordinal);
    row
}

#[derive(Default)]
struct Node {
    start: Option<DateTime<Utc>>,
    end: Option<DateTime<Utc>>,
    status: Option<String>,
    parent: Option<String>,
    retry_of: Option<String>,
}
impl Node {
    fn apply(&mut self, e: &Event) {
        if e.kind.ends_with(".started") {
            self.start = Some(e.event_time);
        } else {
            self.end = Some(e.event_time);
            self.status = e.status.clone();
        }
        if e.parent_run_id.is_some() {
            self.parent = e.parent_run_id.clone();
        }
        if e.retry_of.is_some() {
            self.retry_of = e.retry_of.clone();
        }
    }
    fn status(&self) -> &str {
        self.status.as_deref().unwrap_or("open")
    }
}
#[derive(Default)]
struct Run {
    digest: Sha256,
    root: Node,
    attempts: BTreeMap<String, Node>,
    attrs: RunAttributes,
}

pub fn decode(project: &str, batches: Vec<RegisteredBatch>) -> Result<(Vec<Value>, Vec<Fact>)> {
    let mut raw = Vec::new();
    let mut incoming = Vec::new();
    for batch in batches {
        let source = if batch.protocol == trajectory_adapters::NATIVE {
            "native"
        } else {
            "otlp"
        };
        let r = batch.receipt;
        let events = trajectory_adapters::events(&batch.protocol, &batch.body)?;
        ensure!(
            events.len() == r.event_count as usize,
            "receipt event count disagrees with admitted bytes"
        );
        for (ordinal, event) in events.into_iter().enumerate() {
            let position = Receipt {
                ordinal: ordinal as u32,
                ..r.clone()
            };
            let row = json!({
                "project_id": project, "source_ns": source, "protocol": batch.protocol,
                "batch_token": batch.token, "evidence_ref": batch.evidence_ref,
                "trace_id": event.trace_id, "event_id": event.event_id,
            });
            raw.push(with_position(row, &position));
            incoming.push(Fact {
                source,
                event,
                position,
            });
        }
    }
    Ok((raw, incoming))
}

pub fn fold(scope: &Scope, incoming: Vec<Fact>, prior: &[Value]) -> Result<[Vec<Value>; 3]> {
    let project = &scope.project;
    let mut facts = BTreeMap::new();
    for row in prior {
        let source = match row["source_ns"].as_str() {
            Some("native") => "native",
            Some("otlp") => "otlp",
            _ => anyhow::bail!("unknown source in predecessor"),
        };
        let event: Event = serde_json::from_value(row.clone())?;
        let position = Receipt {
            incarnation: serde_json::from_value(row["incarnation"].clone())?,
            partition: serde_json::from_value(row["partition"].clone())?,
            batch_seq: row["batch_seq"].as_i64().context("batch sequence")?,
            ordinal: serde_json::from_value(row["ordinal"].clone())?,
            event_count: 0,
        };
        facts.insert(
            (source, event.trace_id.clone(), event.event_id.clone()),
            Fact {
                source,
                event,
                position,
            },
        );
    }
    for fact in incoming {
        let key = (
            fact.source,
            fact.event.trace_id.clone(),
            fact.event.event_id.clone(),
        );
        if facts.get(&key).is_none_or(|old| fact.rank() > old.rank()) {
            facts.insert(key, fact);
        }
    }
    let mut ordered: Vec<_> = facts.into_values().collect();
    ordered.sort_by(|a, b| {
        (a.event.event_time, &a.event.event_id).cmp(&(b.event.event_time, &b.event.event_id))
    });
    let mut runs = BTreeMap::<_, Run>::new();
    let mut events = Vec::new();
    let mut links = BTreeMap::new();
    let owner = scope.name();
    for fact in ordered {
        let e = fact.event;
        for link in &e.links {
            let target = link.scope.as_deref().unwrap_or(&owner);
            let ns = link.source_ns.as_deref().unwrap_or(fact.source);
            let from = trajectory_trace::ordering::endpoint_key(
                &owner,
                fact.source,
                &e.trace_id,
                &e.run_id,
                e.attempt_id.as_deref(),
            );
            let to = trajectory_trace::ordering::endpoint_key(
                target,
                ns,
                &link.trace_id,
                &link.run_id,
                link.attempt_id.as_deref(),
            );
            let row = json!({"project_id":project, "source_ns":fact.source, "trace_id":e.trace_id, "run_id":e.run_id,
                "kind":link.kind, "from_id":e.attempt_id.as_ref().unwrap_or(&e.run_id), "from_attempt_id":e.attempt_id,
                "to_id":link.attempt_id.as_ref().unwrap_or(&link.run_id), "to_scope":target, "to_source_ns":ns,
                "to_trace_id":link.trace_id, "to_run_id":link.run_id, "to_attempt_id":link.attempt_id,
                "from_key":from, "to_key":to, "event_id":e.event_id, "revision":e.revision});
            links
                .entry((from, link.kind, to))
                .or_insert_with(|| with_position(row, &fact.position));
        }
        let run = runs
            .entry((fact.source, e.trace_id.clone(), e.run_id.clone()))
            .or_default();
        if e.attempt_id.is_none() {
            let a = &e.attributes;
            if a.document.is_some() {
                run.attrs.document.clone_from(&a.document);
            }
            if a.cost_units.is_some() {
                run.attrs.cost_units = a.cost_units;
                run.attrs.cost_currency.clone_from(&a.cost_currency);
                run.attrs.cost_scale = a.cost_scale;
            }
            if a.thread_id.is_some() {
                run.attrs.thread_id.clone_from(&a.thread_id);
            }
            if a.turn_id.is_some() {
                run.attrs.turn_id.clone_from(&a.turn_id);
            }
            if a.user_id.is_some() {
                run.attrs.user_id.clone_from(&a.user_id);
            }
            if a.total_tokens.is_some() {
                run.attrs.total_tokens = a.total_tokens;
            }
            if a.messages.is_some() {
                run.attrs.messages.clone_from(&a.messages);
            }
            if a.payload_ref.is_some() {
                run.attrs.payload_ref.clone_from(&a.payload_ref);
            }
        }
        let node = match &e.attempt_id {
            Some(id) => run.attempts.entry(id.clone()).or_default(),
            None => &mut run.root,
        };
        node.apply(&e);
        // Hash winning facts in event order, independent of receipt or delivery count.
        run.digest.update(serde_json::to_vec(&e)?);
        run.digest.update(b"\n");
        let key = identity_key(scope, fact.source, &e.trace_id, &e.event_id);
        let mut row = serde_json::to_value(e)?;
        row["identity_key"] = json!(key);
        row["source_ns"] = json!(fact.source);
        row["project_id"] = json!(project);
        events.push(with_position(row, &fact.position));
    }

    let mut run_rows = Vec::new();
    let mut edges: Vec<_> = links.into_values().collect();
    for ((source, trace, id), run) in runs {
        let failed = run
            .attempts
            .values()
            .filter(|a| matches!(a.status(), "error" | "timeout"))
            .count();
        let start_ns = run
            .root
            .start
            .map(|t| t.timestamp_nanos_opt().context("out-of-range run start"))
            .transpose()?;
        let order_key =
            trajectory_trace::ordering::RunOrder::Newest.key(scope, start_ns, &id, &source, &trace);
        let oldest_key =
            trajectory_trace::ordering::RunOrder::Oldest.key(scope, start_ns, &id, &source, &trace);
        let is_root = run.root.parent.is_none();
        let latency_window = run
            .root
            .start
            .and(run.root.end)
            .map(|t| trajectory_model::five_minute_window(t.timestamp()));
        let status_key = format!(
            "{}{order_key}",
            trajectory_trace::ordering::component(run.root.status())
        );
        run_rows.push(
            json!({"project_id":project,"source_ns":source,"trace_id":trace,"run_id":id,
            "tenant_id":scope.tenant,"start_order_key":order_key,"status_order_key":status_key,
            "oldest_order_key":oldest_key, "root_newest_key":is_root.then_some(&order_key),
            "root_oldest_key":is_root.then_some(&oldest_key),
            "stream_window_epoch_s":latency_window,"parent_run_id":run.root.parent,"status":run.root.status(),"start_time":run.root.start,
            "end_time":run.root.end,"failed_attempts":failed,"fact_digest":hex::encode(run.digest.finalize())}),
        );
        run_rows
            .last_mut()
            .unwrap()
            .as_object_mut()
            .unwrap()
            .extend(
                serde_json::to_value(run.attrs)?
                    .as_object()
                    .unwrap()
                    .clone(),
            );
        let edge = |kind: &str, from: &str, to: &str| {
            json!({"project_id":project,"source_ns":source,
            "trace_id":trace,"run_id":id,"kind":kind,"from_id":from,"to_id":to})
        };
        if let Some(parent) = &run.root.parent {
            edges.push(edge("parent", &id, parent));
        }
        for (attempt, node) in run.attempts {
            let mut child = edge("attempt_of", &attempt, &id);
            child["start_time"] = json!(node.start);
            child["end_time"] = json!(node.end);
            child[trajectory_model::STREAM_WINDOW] = json!(
                node.end
                    .map(|t| trajectory_model::five_minute_window(t.timestamp()))
            );
            child["status"] = json!(node.status());
            child["retry_of"] = json!(node.retry_of);
            edges.push(child);
            if let Some(prior) = node.retry_of {
                edges.push(edge("retry_of", &attempt, &prior));
            }
        }
    }
    Ok([events, run_rows, edges])
}
