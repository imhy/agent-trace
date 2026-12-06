use super::Reader;
use serde_json::Value;
use std::collections::{BTreeMap, BTreeSet};

pub struct Observation {
    pub tool: String,
    pub model: String,
    pub producer: String,
    pub instrumentation: String,
    pub run_type: String,
    minute: i64,
    failed: bool,
    model_signal: bool,
}
impl Observation {
    pub fn from(row: &Value, doc: &Value, r: &Reader, scope: &str) -> Self {
        let field = |k: &str| {
            if r.grants[scope].paths.contains(&vec![k.to_string()]) {
                doc[k].as_str().unwrap_or("").to_owned()
            } else {
                String::new()
            }
        };
        let error = field("error").to_lowercase();
        let minute = row["start_time"]
            .as_str()
            .and_then(|s| chrono::DateTime::parse_from_rfc3339(s).ok())
            .map(|t| t.timestamp().div_euclid(60))
            .unwrap_or(i64::MIN);
        Self {
            tool: field("tool_name"),
            model: field("model_name"),
            producer: field("producer_version"),
            instrumentation: field("instrumentation_version"),
            run_type: field("run_type"),
            minute,
            failed: matches!(row["status"].as_str(), Some("error" | "timeout")),
            model_signal: row["status"] == "timeout"
                || error.contains("timeout")
                || error.contains("schema")
                || error.contains("ttft"),
        }
    }
}
pub type Id<'a> = (&'a str, &'a str, &'a str);
pub fn labels<'a>(
    obs: &BTreeMap<Id<'a>, Observation>,
    signatures: &BTreeMap<(&'a str, &'a str), String>,
    retry: &BTreeMap<(&'a str, &'a str), BTreeSet<&'a str>>,
) -> BTreeMap<Id<'a>, &'static str> {
    let mut out = BTreeMap::new();
    for (&id, o) in obs.iter().filter(|(_, o)| o.failed) {
        let key = (id.0, id.1);
        let wl = &signatures[&key];
        let recent = |p: &Observation| {
            o.minute != i64::MIN
                && o.minute.abs_diff(p.minute) <= 5
                && !o.instrumentation.is_empty()
                && o.instrumentation == p.instrumentation
        };
        let peers = obs.iter().filter(|(i, p)| **i != id && recent(p));
        let repeats = retry.get(&key).is_some_and(|edges| edges.len() >= 3);
        let cause = if repeats {
            "INFINITE_RETRY_LOOP"
        } else if !o.tool.is_empty()
            && peers.clone().any(|(i, p)| {
                p.failed
                    && p.tool == o.tool
                    && p.producer != o.producer
                    && signatures[&(i.0, i.1)] != *wl
            })
        {
            "TOOL_ENVIRONMENT_OUTAGE"
        } else if !o.model.is_empty()
            && o.model_signal
            && peers.clone().any(|(i, p)| {
                p.failed
                    && p.model_signal
                    && p.model == o.model
                    && p.producer != o.producer
                    && signatures[&(i.0, i.1)] == *wl
            })
        {
            "MODEL_PROVIDER_DEGRADATION"
        } else if !o.producer.is_empty()
            && peers.clone().any(|(i, p)| {
                !p.failed
                    && p.producer != o.producer
                    && p.run_type == o.run_type
                    && signatures[&(i.0, i.1)] != *wl
            })
            && !peers
                .clone()
                .any(|(i, p)| p.producer != o.producer && signatures[&(i.0, i.1)] == *wl)
        {
            "PROMPT_OR_AGENT_CODE_REGRESSION"
        } else {
            "UNDETERMINED"
        };
        out.insert(id, cause);
    }
    out
}
