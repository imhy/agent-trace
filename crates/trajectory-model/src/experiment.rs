//! Dataset membership and feedback share the journal cut with trace events.
use anyhow::{Result, ensure};
use serde::{Deserialize, Serialize};

pub const TABLE: &str = "experiment_observations";
pub const MEMBERSHIP: &str = "experiment_membership";
pub const CURRENT_FEEDBACK: &str = "feedback_current";

pub fn subject_key(source: &str, trace: &str, run: &str) -> Result<String> {
    Ok(serde_json::to_string(&(source, trace, run))?)
}

#[derive(Deserialize, Serialize)]
#[serde(untagged)]
pub enum FeedbackValue {
    Boolean(bool),
    Number(f64),
    Text(String),
}

pub const PROTOCOL: &str = "experiment-v1";

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Batch {
    pub batch_token: String,
    pub partition: i16,
    pub observations: Vec<Observation>,
}

#[derive(Deserialize, Serialize)]
pub struct Observation {
    pub dataset_id: String,
    pub example_id: String,
    #[serde(default)]
    pub revision: u32,
    #[serde(default)]
    pub removed: bool,
    #[serde(flatten)]
    pub relation: Relation,
}

#[derive(Deserialize, Serialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum Relation {
    Example,
    Repetition {
        experiment_id: String,
        source_ns: String,
        trace_id: String,
        run_id: String,
    },
    Feedback {
        experiment_id: String,
        source_ns: String,
        trace_id: String,
        run_id: String,
        feedback_key: String,
        feedback_id: String,
        score: Option<f64>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        value: Option<FeedbackValue>,
    },
}

impl Observation {
    /// Include only identity fields. Revisions and corrected scores address the same fact.
    pub fn identity(&self) -> Result<String> {
        let mut parts = vec![self.dataset_id.as_str(), self.example_id.as_str()];
        match &self.relation {
            Relation::Example => parts.push("example"),
            Relation::Repetition {
                experiment_id,
                source_ns,
                trace_id,
                run_id,
            } => {
                parts.extend(["repetition", experiment_id, source_ns, trace_id, run_id]);
            }
            Relation::Feedback {
                experiment_id,
                source_ns,
                trace_id,
                run_id,
                feedback_key,
                feedback_id,
                ..
            } => {
                parts.extend([
                    "feedback",
                    experiment_id,
                    source_ns,
                    trace_id,
                    run_id,
                    feedback_key,
                    feedback_id,
                ]);
            }
        }
        ensure!(
            parts.iter().all(|p| !p.is_empty() && !p.contains('\0')),
            "invalid experiment identity"
        );
        Ok(serde_json::to_string(&parts)?)
    }
}

pub fn parse(body: &[u8]) -> Result<Batch> {
    let batch: Batch = serde_json::from_slice(body)?;
    ensure!((0..2).contains(&batch.partition), "invalid partition");
    ensure!(
        !batch.batch_token.is_empty()
            && batch.batch_token.len() <= 256
            && !batch.batch_token.contains('\0'),
        "invalid batch token"
    );
    ensure!(!batch.observations.is_empty(), "empty experiment batch");
    for observation in &batch.observations {
        observation.identity()?;
    }
    Ok(batch)
}
