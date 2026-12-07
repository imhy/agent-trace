//! Wire types and deployment settings shared by the Stage B processes.
use anyhow::{Result, ensure};
use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use std::{collections::HashMap, env};

pub fn setting(name: &str, default: &str) -> String {
    env::var(name).unwrap_or_else(|_| default.to_owned())
}
pub fn database_url() -> String {
    setting(
        "DATABASE_URL",
        "postgres://trajectory:trajectory-local@127.0.0.1:5432/trajectory",
    )
}
pub fn api_token() -> Result<String> {
    let token = setting("TRAJECTORY_API_TOKEN", "trajectory-local");
    ensure!(!token.is_empty(), "TRAJECTORY_API_TOKEN must have a value");
    Ok(token)
}
mod arguments;
pub mod experiment;
pub mod policy;
pub use arguments::argument_digest;
pub mod scope;
pub use scope::Scope;
pub const PROJECT: &str = "trajectory";
pub const TOOL_ERRORS: &str = "tool_errors_per_5m";
pub const REPLAY: &str = "trace_replay";
pub const PAYLOAD_BINDINGS: &str = "payload_bindings";
pub const TURN_SUMMARIES: &str = "thread_turn_summaries";
pub const TRACE_SUMMARIES: &str = "trace_summaries";
pub const ACTIVITY: &str = "completed_root_usage_5m";
pub const CONTRIBUTIONS: &str = "run_contributions";
pub const STREAM_WINDOW: &str = "stream_window_epoch_s";

pub fn five_minute_window(epoch_seconds: i64) -> i64 {
    epoch_seconds.div_euclid(300) * 300
}
pub const LATENCY: &str = "latency_per_5m";
pub const TABLES: [&str; 6] = [
    "raw_receipts",
    "events",
    "runs",
    "trace_edges",
    TOOL_ERRORS,
    LATENCY,
];

/// In the crash suite, signal the harness and wait for its SIGKILL.
#[inline]
pub fn crash_checkpoint(_point: &str) {
    #[cfg(feature = "crash-tests")]
    if env::var("TRAJECTORY_TEST_PAUSE_AT").as_deref() == Ok(_point) {
        let path = env::var_os("TRAJECTORY_TEST_READY_FILE").expect("checkpoint marker path");
        std::fs::write(path, _point).expect("write checkpoint marker");
        loop {
            std::thread::park();
        }
    }
}

#[derive(Clone)]
pub struct Storage {
    pub bucket: String,
    pub endpoint: String,
    pub key: String,
    pub secret: String,
    pub region: String,
}
impl Storage {
    pub fn from_env() -> Self {
        Self {
            bucket: setting("TRAJECTORY_BUCKET", "trajectory"),
            endpoint: setting("AWS_ENDPOINT_URL", "http://127.0.0.1:9000"),
            key: setting("AWS_ACCESS_KEY_ID", "trajectory"),
            secret: setting("AWS_SECRET_ACCESS_KEY", "trajectory-local"),
            region: setting("AWS_REGION", "us-east-1"),
        }
    }
    pub fn object_store(&self) -> Result<std::sync::Arc<dyn object_store::ObjectStore>> {
        Ok(std::sync::Arc::new(
            object_store::aws::AmazonS3Builder::new()
                .with_bucket_name(&self.bucket)
                .with_region(&self.region)
                .with_endpoint(&self.endpoint)
                .with_allow_http(self.endpoint.starts_with("http://"))
                .with_access_key_id(&self.key)
                .with_secret_access_key(&self.secret)
                .build()?,
        ))
    }
    pub fn options(&self) -> HashMap<String, String> {
        HashMap::from([
            ("aws_endpoint".into(), self.endpoint.clone()),
            ("aws_access_key_id".into(), self.key.clone()),
            ("aws_secret_access_key".into(), self.secret.clone()),
            ("aws_region".into(), self.region.clone()),
            (
                "allow_http".into(),
                self.endpoint.starts_with("http://").to_string(),
            ),
            ("aws_virtual_hosted_style_request".into(), "false".into()),
        ])
    }
}

#[derive(Clone, Debug, Deserialize, Serialize, PartialEq)]
pub struct Event {
    pub trace_id: String,
    pub run_id: String,
    pub event_id: String,
    pub kind: String,
    pub event_time: DateTime<Utc>,
    #[serde(default)]
    pub revision: u32,
    pub status: Option<String>,
    pub attempt_id: Option<String>,
    pub retry_of: Option<String>,
    pub parent_run_id: Option<String>,
    /// Directed relationships asserted by this winning fact. Missing scope
    /// and namespace inherit those of the originating event.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub links: Vec<TraceLink>,
    #[serde(flatten, default)]
    pub attributes: RunAttributes,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Ord, PartialOrd, Deserialize, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum LinkKind {
    Link,
    Spawn,
    Join,
    SendReceive,
    Continuation,
    Corrects,
}

#[derive(Clone, Debug, PartialEq, Eq, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct TraceLink {
    pub kind: LinkKind,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub scope: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub source_ns: Option<String>,
    pub trace_id: String,
    pub run_id: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub attempt_id: Option<String>,
}

/// A message belongs to its run. Its optional content is read through the
/// current grant on the referenced path in the run document.
#[derive(Clone, Debug, PartialEq, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct MessageRef {
    pub id: String,
    pub role: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub content_path: Option<Vec<String>>,
}

/// Optional values retain old event digests when absent.
#[derive(Clone, Debug, Default, PartialEq, Deserialize, Serialize)]
pub struct RunAttributes {
    #[serde(skip_serializing_if = "Option::is_none")]
    pub document: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub cost_units: Option<i64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub cost_currency: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub cost_scale: Option<u8>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub thread_id: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub turn_id: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub user_id: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub total_tokens: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub messages: Option<Vec<MessageRef>>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub payload_ref: Option<String>,
}
#[derive(Deserialize, Serialize)]
pub struct NativeBatch {
    pub batch_token: String,
    pub partition: i16,
    pub events: Vec<Event>,
}
