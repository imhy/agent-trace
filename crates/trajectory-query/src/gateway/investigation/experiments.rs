//! Compare experiment repetitions at a sealed release with the current example and run grants.
use super::*;
use serde::{Deserialize, Serialize};
use std::collections::BTreeSet;

#[derive(Clone, Deserialize, Serialize, PartialEq)]
#[serde(deny_unknown_fields)]
struct Selection {
    scope: String,
    dataset_id: String,
    experiments: Vec<String>,
    feedback_key: String,
    feedback_id: Option<String>,
    #[serde(default)]
    status_by_experiment: BTreeMap<String, String>,
}

#[derive(Deserialize)]
struct Request {
    #[serde(flatten)]
    selection: Selection,
    #[serde(default)]
    exhaustive: bool,
    release: Option<i64>,
    cursor: Option<String>,
    size: Option<usize>,
}

#[derive(Serialize, Deserialize)]
struct Page {
    selection: Selection,
    release: i64,
    policy: String,
    after: String,
}

// Each accepted change remains available at its pinned journal cut. Resolve equal
// revisions using the same partition-major receipt order as normalized trace facts.
const COMPARE: &str = "WITH members AS (
 SELECT * FROM {membership} WHERE dataset_id=$1 AND example_id>$3 AND NOT removed
), scores AS (
 SELECT *, ROW_NUMBER() OVER (PARTITION BY example_id, experiment_id, source_ns, trace_id, run_id
 ORDER BY feedback_id) AS choice, COUNT(*) OVER (PARTITION BY example_id, experiment_id, source_ns, trace_id, run_id) AS feedback_count
 FROM {feedback} WHERE dataset_id=$1 AND example_id>$3 AND NOT removed AND feedback_key = $2 AND ($4 = '' OR feedback_id = $4)
), reps AS (
 SELECT m.example_id, m.experiment_id, m.source_ns, m.trace_id, m.run_id, s.score, s.feedback_count, r.status
 FROM members m JOIN runs r ON r.source_ns=m.source_ns AND r.trace_id=m.trace_id AND r.run_id=m.run_id
 LEFT JOIN scores s ON s.example_id=m.example_id AND s.experiment_id=m.experiment_id
 AND s.source_ns=m.source_ns AND s.trace_id=m.trace_id AND s.run_id=m.run_id AND s.choice=1
 WHERE m.kind='repetition'
)
 SELECT e.example_id, r.experiment_id, r.source_ns, r.trace_id, r.run_id, r.status, r.score, r.feedback_count
 FROM members e LEFT JOIN reps r ON r.example_id=e.example_id WHERE e.kind='example'
 ORDER BY e.example_id, r.score DESC NULLS LAST, r.run_id, r.source_ns, r.trace_id";

pub(super) async fn query(
    server: &Server,
    reader: &Reader,
    value: Value,
    export: bool,
) -> Result<Value> {
    let req: Request = serde_json::from_value(value)?;
    let selection = req.selection;
    let mut release_id = req.release;
    let mut after = String::new();
    let size = req.size.unwrap_or(100);
    ensure!((1..=256).contains(&size), "invalid page size");
    ensure!(
        !export || req.cursor.is_none() && req.size.is_none() && release_id.is_some(),
        "export requires a pinned whole comparison"
    );
    ensure!(
        !selection.dataset_id.is_empty() && !selection.feedback_key.is_empty(),
        "missing dataset or feedback key"
    );
    let experiments: BTreeSet<_> = selection.experiments.iter().collect();
    ensure!(
        (1..=64).contains(&experiments.len())
            && experiments.len() == selection.experiments.len()
            && experiments.iter().all(|id| !id.is_empty())
            && selection
                .status_by_experiment
                .keys()
                .all(|id| experiments.contains(id)),
        "invalid experiment columns"
    );
    if let Some(cursor) = req.cursor {
        let page: Page = handles::open(&server.key, "experiment-page-v1", &cursor)?;
        ensure!(
            page.selection == selection && page.policy == reader.policy,
            "comparison selection or grant changed"
        );
        ensure!(
            release_id.is_none_or(|id| id == page.release),
            "comparison release changed"
        );
        release_id = Some(page.release);
        after = page.after;
    }
    let gateway = server.project(reader, &selection.scope)?;
    let release = gateway.catalog.release(release_id).await?;
    let indexed = !req.exhaustive
        && release
            .tables
            .contains_key(trajectory_model::experiment::MEMBERSHIP);
    let membership = if indexed {
        trajectory_model::experiment::MEMBERSHIP
    } else {
        "experiment_membership_history"
    };
    let mut by_example = BTreeMap::new();
    if release
        .tables
        .contains_key(trajectory_model::experiment::TABLE)
    {
        let grant = &reader.grants[&selection.scope];
        let params = [
            selection.dataset_id.as_str(),
            selection.feedback_key.as_str(),
            after.as_str(),
            selection.feedback_id.as_deref().unwrap_or(""),
        ]
        .map(|s| ScalarValue::Utf8(Some(s.to_owned())))
        .to_vec();
        let feedback = if req.exhaustive {
            "feedback_history_winners"
        } else {
            "feedback_current"
        };
        let sql = COMPARE
            .replace("{membership}", membership)
            .replace("{feedback}", feedback);
        for row in pinned_rows(gateway, &release, &sql, params).await? {
            let example = string(&row, "example_id")?.to_owned();
            if grant
                .hidden_examples
                .contains(&(selection.dataset_id.clone(), example.clone()))
            {
                continue;
            }
            let cells = by_example
                .entry(example)
                .or_insert_with(|| vec![Vec::new(); selection.experiments.len()]);
            let Some(column) = row["experiment_id"].as_str() else {
                continue;
            };
            let Some(i) = selection.experiments.iter().position(|id| id == column) else {
                continue;
            };
            if !reader.visible(&selection.scope, &row["run_id"])
                || selection
                    .status_by_experiment
                    .get(column)
                    .is_some_and(|s| row["status"].as_str() != Some(s))
            {
                continue;
            }
            ensure!(
                row["feedback_count"].as_i64().unwrap_or(0) <= 1,
                "multiple feedback IDs match this repetition, select a feedback_id"
            );
            cells[i].push(json!({"source_ns":row["source_ns"], "trace_id":row["trace_id"], "run_id":row["run_id"], "score":row["score"]}));
        }
    }
    let more = !export && by_example.len() > size;
    let rows: Vec<_> = by_example
        .into_iter()
        .take(if export { usize::MAX } else { size })
        .map(|(example, cells)| json!({"example_id":example,"cells":cells}))
        .collect();
    let next = if more {
        Some(handles::sign(
            &server.key,
            "experiment-page-v1",
            &Page {
                selection: selection.clone(),
                release: release.id,
                policy: reader.policy.clone(),
                after: string(rows.last().unwrap(), "example_id")?.into(),
            },
        )?)
    } else {
        None
    };
    let mut result = json!({"membership":membership,"release":release.id,"dataset_id":selection.dataset_id,"experiments":selection.experiments,"rows":rows,"next":next});
    if export {
        result["sha256"] = json!(hex::encode(Sha256::digest(serde_json::to_vec(&(
            &selection, release.id, &rows
        ))?)));
    }
    Ok(result)
}
