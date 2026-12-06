//! GetTrace request and page format. Parent and retry links remain usable across pages.
use serde::{Deserialize, Serialize};
use serde_json::Value;

#[derive(Debug, Serialize, Deserialize)]
pub struct TraceRequest {
    pub project: String,
    pub trace_id: String,
    pub release: Option<String>,
    pub page_size: usize,
    pub cursor: Option<String>,
}
#[derive(Debug, Serialize, Deserialize)]
pub struct TracePage {
    pub release: String,
    pub nodes: Vec<Value>,
    pub next_cursor: Option<String>,
}

pub mod directory;
pub mod sidecar;

#[derive(Serialize, Deserialize)]
pub struct RunRequest {
    pub project: String,
    pub source_ns: String,
    pub trace_id: String,
    pub run_id: String,
    pub release: Option<String>,
}
