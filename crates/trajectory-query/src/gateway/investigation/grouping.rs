//! Deterministic clustering of failure observations on one authorized release.
use super::{Reader, Server, cut, pinned_rows, string};
use anyhow::{Result, ensure};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use std::collections::{BTreeMap, BTreeSet};

const MODEL: &str = "word-bigram-hashing-384/v1";
const FINGERPRINT: &str = "directed-typed-wl/3/v1";
const MIN_COSINE: f64 = 0.80;

fn hash(value: &impl serde::Serialize) -> String {
    hex::encode(Sha256::digest(
        serde_json::to_vec(value).expect("serializable feature"),
    ))
}
fn embedding(text: &str) -> Vec<f64> {
    let mut bins = vec![0.0; 384];
    let lower = text.to_lowercase();
    let tokens: Vec<_> = lower
        .split(|c: char| !c.is_alphanumeric())
        .filter(|s| !s.is_empty())
        .collect();
    for n in [1, 2] {
        for token in tokens.windows(n) {
            let h = Sha256::digest(token.join(" ").as_bytes());
            let i = u16::from_be_bytes([h[0], h[1]]) as usize % bins.len();
            bins[i] += if h[2] & 1 == 0 { 1.0 } else { -1.0 };
        }
    }
    let norm = bins.iter().map(|x| x * x).sum::<f64>().sqrt();
    if norm > 0.0 {
        for x in &mut bins {
            *x /= norm;
        }
    }
    bins
}

type Node = (String, String, String);
#[derive(Default)]
struct Graph {
    colors: BTreeMap<Node, String>,
    links: BTreeMap<Node, Vec<(String, Node)>>,
}
impl Graph {
    fn link(&mut self, source: Node, dest: Node, kind: &str) {
        self.links
            .entry(source.clone())
            .or_default()
            .push((format!("out/{kind}"), dest.clone()));
        self.links
            .entry(dest)
            .or_default()
            .push((format!("in/{kind}"), source));
    }
    fn fingerprint(&self) -> String {
        let mut colors = self.colors.clone();
        for _ in 0..3 {
            colors = colors
                .iter()
                .map(|(node, label)| {
                    let mut adjacent: Vec<_> = self
                        .links
                        .get(node)
                        .into_iter()
                        .flatten()
                        .filter_map(|(kind, target)| colors.get(target).map(|c| (kind, c)))
                        .collect();
                    adjacent.sort_unstable();
                    (node.clone(), hash(&(label, adjacent)))
                })
                .collect();
        }
        let mut labels: Vec<_> = colors.into_values().collect();
        labels.sort_unstable();
        hash(&(FINGERPRINT, labels))
    }
}
fn run_node(id: &str) -> Node {
    ("run".into(), id.into(), String::new())
}
fn attempt(run: &str, id: &str) -> Node {
    ("attempt".into(), run.into(), id.into())
}

pub(super) async fn query(s: &Server, r: &Reader, v: &Value) -> Result<Value> {
    let scope = string(v, "scope")?;
    let g = s.project(r, scope)?;
    let release = cut(g, v).await?;
    ensure!(
        r.grants[scope].paths.contains(&vec!["error".into()]),
        "error field access denied"
    );
    let structural = match v
        .get("method")
        .and_then(Value::as_str)
        .unwrap_or("structural")
    {
        "structural" => true,
        "embedding" => false,
        _ => anyhow::bail!("unknown grouping method"),
    };
    let runs = pinned_rows(
        g,
        &release,
        "SELECT * FROM runs ORDER BY source_ns,trace_id,run_id",
        vec![],
    )
    .await?;
    let edges = pinned_rows(g, &release, "SELECT * FROM trace_edges", vec![]).await?;
    let mut graphs = BTreeMap::<(&str, &str), Graph>::new();
    let mut failures = Vec::new();
    let mut observed = BTreeMap::new();
    let mut retries = BTreeMap::new();
    let indexed = v["index"].as_str() == Some("hnsw");
    for row in &runs {
        if !r.visible(scope, &row["run_id"]) {
            continue;
        }
        let (source, trace, id) = (
            string(row, "source_ns")?,
            string(row, "trace_id")?,
            string(row, "run_id")?,
        );
        let doc: Value = crate::search::document::object_fields(row["document"].as_str(), |key| {
            r.grants[scope].paths.contains(&vec![key.to_owned()])
        });
        let context = super::causes::Observation::from(row, &doc, r, scope);
        let color = format!(
            "{:?}",
            (
                &context.run_type,
                &context.tool,
                &context.model,
                string(row, "status")?
            )
        );
        observed.insert((source, trace, id), context);
        graphs
            .entry((source, trace))
            .or_default()
            .colors
            .insert(run_node(id), color);
        if matches!(row["status"].as_str(), Some("error" | "timeout")) {
            let text = doc["error"]
                .as_str()
                .unwrap_or(string(row, "status")?)
                .to_owned();
            failures.push((source, trace, id, text));
        }
    }
    for edge in &edges {
        let run = string(edge, "run_id")?;
        if !r.visible(scope, &edge["run_id"]) {
            continue;
        }
        let Some(graph) = graphs.get_mut(&(string(edge, "source_ns")?, string(edge, "trace_id")?))
        else {
            continue;
        };
        let from = string(edge, "from_id")?;
        let to = string(edge, "to_id")?;
        match string(edge, "kind")? {
            "parent" if graph.colors.contains_key(&run_node(to)) => {
                graph.link(run_node(from), run_node(to), "parent")
            }
            "attempt_of" => {
                graph.colors.insert(
                    attempt(run, from),
                    format!("attempt/{}", string(edge, "status")?),
                );
                graph.link(attempt(run, from), run_node(to), "attempt_of");
            }
            "retry_of" => {
                graph.link(attempt(run, from), attempt(run, to), "retry_of");
                retries
                    .entry((string(edge, "source_ns")?, string(edge, "trace_id")?))
                    .or_insert_with(BTreeSet::new)
                    .insert(from);
            }
            _ => (),
        }
    }
    let signatures: BTreeMap<_, _> = graphs
        .into_iter()
        .map(|(k, graph)| {
            (
                k,
                if structural {
                    graph.fingerprint()
                } else {
                    String::new()
                },
            )
        })
        .collect();
    // Lexical prototype order is independent of arrival order and run IDs.
    let texts: BTreeSet<_> = failures
        .iter()
        .map(|(src, trace, _, text)| (&signatures[&(*src, *trace)], text))
        .collect();
    let texts: Vec<_> = texts.into_iter().collect();
    let vectors: Vec<_> = texts.iter().map(|(_, text)| embedding(text)).collect();
    let mut index = if indexed && !vectors.is_empty() {
        // Prototype ordinals are valid only for this ordered, authorized population.
        let generation = hash(&(
            "ivf-hnsw-sq-l2-tail/v2",
            scope,
            &r.policy,
            release.id,
            release.tables.get("runs"),
            release.tables.get("trace_edges"),
            MODEL,
            FINGERPRINT,
            structural,
            &failures,
            &texts,
        ));
        Some(super::failure_index::Neighbors::open(generation, &vectors).await?)
    } else {
        None
    };
    let mut prototypes: Vec<(usize, &String, Vec<f64>, String)> = Vec::new();
    let mut assignment = BTreeMap::new();
    let mut recall_hits = 0;
    let mut recall_total = 0;
    let mut tail_self_hits = 0;
    let mut neighbor_times_ms = Vec::new();
    let audit = v["audit_recall"] == true;
    for (i, (sig, text)) in texts.into_iter().enumerate() {
        let vec = vectors[i].clone();
        let candidates = if let Some(idx) = &mut index {
            let k = v["neighbors"].as_u64().unwrap_or(32).clamp(1, 256) as usize;
            // Future observations and prototypes with a different structure
            // cannot receive this assignment. Filter them before selecting K.
            let eligible: Vec<_> = prototypes
                .iter()
                .filter(|(_, s, _, _)| *s == sig)
                .map(|(j, _, _, _)| *j)
                .collect();
            let started = std::time::Instant::now();
            let candidates = idx.query(&vec, k, Some(&eligible), audit).await?;
            if !eligible.is_empty() && v["measure_search"] == true {
                neighbor_times_ms.push(started.elapsed().as_secs_f64() * 1000.0);
            }
            if audit {
                let ids = idx.query(&vec, k, None, true).await?;
                // At the Kth exact L2 distance, tied neighbors are interchangeable.
                let distances: Vec<f64> = vectors
                    .iter()
                    .map(|other| {
                        vec.iter()
                            .zip(other)
                            .map(|(&a, &b)| {
                                let delta = f64::from(a as f32) - f64::from(b as f32);
                                delta * delta
                            })
                            .sum()
                    })
                    .collect();
                let limit = k.min(distances.len());
                let mut ranked = distances.clone();
                let (_, boundary, _) = ranked.select_nth_unstable_by(limit - 1, f64::total_cmp);
                let strictly_closer = distances.iter().filter(|&&d| d < *boundary).count();
                let closer_hits = ids.iter().filter(|&&j| distances[j] < *boundary).count();
                let tied_hits = ids.iter().filter(|&&j| distances[j] == *boundary).count();
                recall_total += limit;
                recall_hits += closer_hits + tied_hits.min(limit - strictly_closer);
                if i >= idx.covered && ids.contains(&i) {
                    tail_self_hits += 1;
                }
            }
            Some(candidates)
        } else {
            None
        };
        let best = prototypes
            .iter()
            .filter(|(j, s, _, _)| {
                s == &sig && candidates.as_ref().is_none_or(|ids| ids.contains(j))
            })
            .map(|(_, _, other, id)| {
                let cosine = vec.iter().zip(other).map(|(a, b)| a * b).sum::<f64>();
                (cosine, id)
            })
            .filter(|(score, _)| *score >= MIN_COSINE)
            .max_by(|a, b| a.0.total_cmp(&b.0).then_with(|| b.1.cmp(a.1)));
        let id = match best {
            Some((_, id)) => id.clone(),
            None => {
                let id = hash(&(MODEL, sig, text));
                prototypes.push((i, sig, vec, id.clone()));
                id
            }
        };
        assignment.insert((sig, text), id);
    }
    let causes = super::causes::labels(&observed, &signatures, &retries);
    let mut groups = BTreeMap::<String, Vec<Value>>::new();
    for (source, trace, id, text) in &failures {
        let sig = &signatures[&(*source, *trace)];
        groups
            .entry(assignment[&(sig, text)].clone())
            .or_default()
            .push(json!({"source_ns":source,"trace_id":trace,"run_id":id,"cause":causes[&(*source,*trace,*id)]}));
    }
    let groups: Vec<_> = groups
        .into_iter()
        .map(|(id, runs)| json!({"id":id,"count":runs.len(),"runs":runs}))
        .collect();
    Ok(
        json!({"scope":scope,"release":release.id,"model":MODEL,"fingerprint":FINGERPRINT,
               "cosine_threshold":MIN_COSINE,"groups":groups,"index_plan":index.as_ref().map(|i|if audit {&i.plan} else {&i.assignment_plan}),
               "assignment_plan":index.as_ref().map(|i|&i.assignment_plan),
               "indexed_rows":index.as_ref().map(|i|i.covered),"unindexed_rows":index.as_ref().map(|i|i.tail),
               "index_generation":index.as_ref().map(|i|&i.generation),"tail_self_hits":tail_self_hits,
               "index_build_ms":index.as_ref().and_then(|i|i.build_ms),"neighbor_times_ms":neighbor_times_ms,
               "recall_hits":recall_hits,"recall_total":recall_total}),
    )
}
