//! Versioned replay rows ordered by the trace's explicit causal dependencies.
use super::{read_rows, seal};
use anyhow::{Context, Result, ensure};
use arrow_schema::{DataType, Field, Schema, TimeUnit};
use chrono::{DateTime, Utc};
use datafusion::prelude::{col, lit};
use petgraph::{algo::kosaraju_scc, graph::DiGraph, visit::EdgeRef};
use serde_json::{Value, json};
use std::{
    collections::{BTreeMap, BTreeSet},
    sync::Arc,
};
use trajectory_catalog::{TableVersion, Tables};
use trajectory_model::{REPLAY, Storage};

pub(super) fn schema() -> Arc<Schema> {
    use DataType::{Int64, Utf8};
    let mut fields: Vec<_> = [
        "project_id",
        "source_ns",
        "trace_id",
        "run_id",
        "kind",
        "id",
        "replay_key",
    ]
    .map(|name| Field::new(name, Utf8, false))
    .into();
    fields.extend(
        ["parent_id", "retry_of", "status", "replay_issue"]
            .map(|name| Field::new(name, Utf8, true)),
    );
    fields.extend(["start_time", "end_time"].map(|name| {
        Field::new(
            name,
            DataType::Timestamp(TimeUnit::Nanosecond, Some("UTC".into())),
            true,
        )
    }));
    fields.extend(["failed_attempts", "revision"].map(|name| Field::new(name, Int64, true)));
    Arc::new(Schema::new(fields))
}

fn field<'a>(row: &'a Value, key: &str) -> Result<&'a str> {
    row[key]
        .as_str()
        .with_context(|| format!("missing replay field {key}"))
}

type Identity = (String, String, bool, String);

fn identity(row: &Value) -> Result<Identity> {
    Ok((
        field(row, "source_ns")?.into(),
        field(row, "run_id")?.into(),
        row["kind"] == "attempt",
        field(row, "id")?.into(),
    ))
}

fn order_trace(rows: &mut [Value]) -> Result<()> {
    let mut graph = DiGraph::new();
    let mut by_id = BTreeMap::new();
    let mut priorities = Vec::new();
    for (i, row) in rows.iter().enumerate() {
        let key = identity(row)?;
        ensure!(
            by_id.insert(key.clone(), graph.add_node(i)).is_none(),
            "duplicate replay node"
        );
        let time = row["start_time"]
            .as_str()
            .or_else(|| row["end_time"].as_str())
            .map(|s| {
                s.parse::<DateTime<Utc>>()?
                    .timestamp_nanos_opt()
                    .context("invalid replay timestamp")
            })
            .transpose()?;
        priorities.push((time, key));
    }
    for (i, row) in rows.iter_mut().enumerate() {
        let node = petgraph::graph::NodeIndex::new(i);
        let (source, run, attempt, _) = &priorities[i].1;
        let mut parents = Vec::new();
        if let Some(parent) = row["parent_id"].as_str() {
            parents.push((source.clone(), parent.into(), false, parent.into()));
        }
        if *attempt && let Some(prior) = row["retry_of"].as_str() {
            parents.push((source.clone(), run.clone(), true, prior.into()));
        }
        for key in parents {
            if let Some(&parent) = by_id.get(&key) {
                graph.add_edge(parent, node, ());
            } else {
                row["replay_issue"] = json!("unresolved_endpoint");
            }
        }
    }
    // Collapse cycles first. Children of a cycle remain independently orderable.
    let mut groups = kosaraju_scc(&graph);
    let key = |n: petgraph::graph::NodeIndex| {
        let (time, id) = &priorities[n.index()];
        (time.is_none(), *time, id.clone())
    };
    let mut membership = vec![0; rows.len()];
    for (group, nodes) in groups.iter_mut().enumerate() {
        nodes.sort_by_key(|n| key(*n));
        for &node in nodes.iter() {
            membership[node.index()] = group;
            if nodes.len() > 1 || graph.find_edge(node, node).is_some() {
                rows[node.index()]["replay_issue"] = json!("cycle");
            }
        }
    }
    let mut children = vec![BTreeSet::new(); groups.len()];
    let mut indegree = vec![0; groups.len()];
    for edge in graph.edge_references() {
        let from = membership[edge.source().index()];
        let to = membership[edge.target().index()];
        if from != to && children[from].insert(to) {
            indegree[to] += 1;
        }
    }
    let mut ready: BTreeSet<_> = groups
        .iter()
        .enumerate()
        .filter(|(i, _)| indegree[*i] == 0)
        .map(|(i, g)| (key(g[0]), i))
        .collect();
    let mut rank = 0u64;
    while let Some((_, group)) = ready.pop_first() {
        for node in &groups[group] {
            let row = &mut rows[node.index()];
            let prefix = trajectory_trace::ordering::component(field(row, "trace_id")?);
            row["replay_key"] = json!(format!("{prefix}{rank:016x}"));
            rank += 1;
        }
        for &child in &children[group] {
            indegree[child] -= 1;
            if indegree[child] == 0 {
                ready.insert((key(groups[child][0]), child));
            }
        }
    }
    ensure!(rank as usize == rows.len(), "incomplete replay ranks");
    Ok(())
}

pub fn nodes(runs: &[Value], edges: &[Value]) -> Result<Vec<Value>> {
    let mut traces: BTreeMap<String, Vec<Value>> = BTreeMap::new();
    for (rows, attempt) in [(runs, false), (edges, true)] {
        for input in rows {
            if attempt && input["kind"] != "attempt_of" {
                continue;
            }
            let mut row = json!({"kind":if attempt {"attempt"} else {"run"},
                "id":input[if attempt {"from_id"} else {"run_id"}],
                "parent_id":input[if attempt {"to_id"} else {"parent_run_id"}]});
            for field in [
                "project_id",
                "source_ns",
                "trace_id",
                "run_id",
                "start_time",
                "end_time",
                "status",
                "retry_of",
                "revision",
                "failed_attempts",
            ] {
                if !input[field].is_null() {
                    row[field] = input[field].clone();
                }
            }
            traces
                .entry(field(input, "trace_id")?.into())
                .or_default()
                .push(row);
        }
    }
    let mut output = Vec::new();
    for (_, mut trace) in traces {
        order_trace(&mut trace)?;
        output.extend(trace);
    }
    Ok(output)
}

pub(super) async fn publish(
    storage: &Storage,
    root: &str,
    manifest: &mut Tables,
    previous: Option<&TableVersion>,
    changed: Option<Vec<Value>>,
) -> Result<()> {
    let uri = format!("s3://{}/{root}/{REPLAY}.lance", storage.bucket);
    let version = if let Some(old) = previous {
        let changed = changed.context("missing incremental replay rows")?;
        if changed.is_empty() {
            old.clone()
        } else {
            let traces: BTreeSet<_> = changed
                .iter()
                .map(|r| field(r, "trace_id"))
                .collect::<Result<_>>()?;
            let predicate = col("trace_id").in_list(traces.into_iter().map(lit).collect(), false);
            // Only replace the rows from this trace. Other roots retain their old fragments.
            let prior = read_rows(storage, old, &[], Some(predicate)).await?;
            let (remove, insert) = super::changes(
                prior,
                changed,
                &["trace_id", "source_ns", "run_id", "kind", "id"],
            )?;
            seal(storage, &uri, REPLAY, Some(old), remove, insert).await?
        }
    } else if let Some(full) = changed {
        seal(storage, &uri, REPLAY, None, None, full).await?
    } else {
        // Legacy releases do not have replay ranks. Build from the exact staged
        // versions so an upgrade never rereads a retired journal prefix.
        let (runs, edges) = tokio::try_join!(
            read_rows(
                storage,
                &manifest["runs"],
                &[
                    "project_id",
                    "source_ns",
                    "trace_id",
                    "run_id",
                    "parent_run_id",
                    "status",
                    "start_time",
                    "end_time",
                    "failed_attempts",
                    "revision"
                ],
                None
            ),
            read_rows(
                storage,
                &manifest["trace_edges"],
                &[
                    "project_id",
                    "source_ns",
                    "trace_id",
                    "run_id",
                    "kind",
                    "from_id",
                    "to_id",
                    "retry_of",
                    "status",
                    "start_time",
                    "end_time"
                ],
                None
            )
        )?;
        seal(storage, &uri, REPLAY, None, None, nodes(&runs, &edges)?).await?
    };
    manifest.insert(REPLAY.into(), version);
    Ok(())
}
