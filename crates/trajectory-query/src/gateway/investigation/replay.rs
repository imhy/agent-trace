use super::{Reader, Server, cut, pinned_rows, string};
use anyhow::{Context, Result, ensure};
use axum::{
    Json,
    extract::State,
    http::{HeaderMap, StatusCode},
    response::{IntoResponse, Response},
};
use base64::{Engine, engine::general_purpose::STANDARD};
use datafusion::common::ScalarValue;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use std::{collections::VecDeque, sync::Arc, time::Instant};
use trajectory_journal::payload::{CachedRecording, Erased};
pub(super) type Recordings = VecDeque<(String, Arc<CachedRecording>)>;
use trajectory_journal::payload::Payloads;

#[derive(Serialize, Deserialize)]
struct Session {
    scope: String,
    source: String,
    trace: String,
    release: i64,
    policy: String,
}

pub(super) async fn open(s: &Server, r: &Reader, v: &Value) -> Result<Value> {
    let scope = string(v, "scope")?;
    let g = s.project(r, scope)?;
    let release = cut(g, v).await?;
    let session = Session {
        scope: scope.into(),
        source: string(v, "source_ns")?.into(),
        trace: string(v, "trace_id")?.into(),
        release: release.id,
        policy: r.policy.clone(),
    };
    Ok(
        json!({"session":crate::handles::sign(&s.key,"mcp-replay-v1",&session)?,"release":release.id}),
    )
}

pub(super) async fn response(s: &Server, r: &Reader, v: &Value) -> Result<Value> {
    let session: Session = crate::handles::open(&s.key, "mcp-replay-v1", string(v, "session")?)?;
    if session.policy != r.policy || !r.visible(&session.scope, &v["run_id"]) {
        return Ok(json!({"status":"revoked"}));
    }
    let g = s.project(r, &session.scope)?;
    let start = Instant::now();
    let digest =
        trajectory_model::argument_digest(v.get("arguments").context("missing arguments")?)?;
    let call = string(v, "call_id")?;
    let params = [
        session.source.as_str(),
        session.trace.as_str(),
        string(v, "run_id")?,
        string(v, "attempt_id")?,
    ]
    .map(|s| ScalarValue::Utf8(Some(s.into())))
    .to_vec();
    let cache_key = serde_json::to_string(&(
        &session.scope,
        &session.trace,
        &session.source,
        session.release,
        &r.policy,
        v["run_id"].as_str(),
        v["attempt_id"].as_str(),
        call,
        &digest,
    ))?;
    let cached = s
        .recordings
        .lock()
        .unwrap()
        .iter()
        .find(|(k, _)| k == &cache_key)
        .map(|(_, rec)| rec.clone());
    if let Some(record) = cached {
        return match record.open(&g.catalog).await {
            Ok(bytes) => Ok(
                json!({"status":"recorded","body":STANDARD.encode(bytes),"cache_hit":true,"resolved_us":start.elapsed().as_micros() as u64}),
            ),
            Err(e) if e.downcast_ref::<Erased>().is_some() => {
                s.recordings
                    .lock()
                    .unwrap()
                    .retain(|(k, _)| k != &cache_key);
                Ok(json!({"status":"erased"}))
            }
            Err(e) => Err(e),
        };
    }
    let release = g.catalog.release(Some(session.release)).await?;
    let found=pinned_rows(g,&release,"SELECT document,payload_ref FROM events WHERE source_ns=$1 AND trace_id=$2 AND run_id=$3 AND attempt_id=$4 AND kind='tool.finished' AND payload_ref IS NOT NULL",params).await?;
    let mut matched = None;
    for row in &found {
        let doc = crate::search::document::object_fields(row["document"].as_str(), |key| {
            key == "recorded_call"
        });
        if doc["recorded_call"]["id"] == call && doc["recorded_call"]["argument_digest"] == digest {
            ensure!(matched.is_none(), "ambiguous recorded call");
            matched = row["payload_ref"].as_str();
        }
    }
    let Some(id) = matched else {
        return Ok(json!({"status":"unmatched"}));
    };
    let lookup_us = start.elapsed().as_micros() as u64;
    let store = Payloads::new(g.catalog.clone(), &g.storage).await?;
    match store.recorded(id).await {
        Ok((bytes, record)) => {
            let mut cache = s.recordings.lock().unwrap();
            cache.retain(|(k, _)| k != &cache_key);
            if cache.len() >= 16 {
                cache.pop_front();
            }
            cache.push_back((cache_key, Arc::new(record)));
            Ok(
                json!({"status":"recorded","body":STANDARD.encode(bytes),"cache_hit":false,"lookup_us":lookup_us,"resolved_us":start.elapsed().as_micros() as u64}),
            )
        }
        Err(e)
            if e.downcast_ref::<trajectory_journal::payload::Erased>()
                .is_some() =>
        {
            Ok(json!({"status":"erased"}))
        }
        Err(e) => Err(e),
    }
}
fn tools() -> Value {
    let string = json!({"type":"string"});
    json!({"tools":[{"name":"mcp_spawn_replay_sandbox","description":"Pin an authorized recorded trace.","inputSchema":{"type":"object","properties":{"scope":string,"trace_id":string,"release":{"type":"integer"},"source_ns":string},"required":["scope","trace_id","source_ns"]}},
        {"name":"replay_tool_call","description":"Read the recorded bytes for an exact tool-call attempt.","inputSchema":{"type":"object","properties":{"session":string,"run_id":string,"attempt_id":string,"call_id":string,"arguments":{"type":"object"}},"required":["session","run_id","attempt_id","call_id","arguments"]}}]})
}

async fn rpc(s: &Server, r: &Reader, v: Value) -> Option<Value> {
    let id = v.get("id").cloned().unwrap_or(Value::Null);
    let error = |code: i64, message: &str| json!({"jsonrpc":"2.0","id":id,"error":{"code":code,"message":message}});
    if v["jsonrpc"] != "2.0" || !v["method"].is_string() {
        return Some(error(-32600, "Invalid Request"));
    }
    if v.get("id").is_none() {
        return None;
    }
    let result = match v["method"].as_str()? {
        "initialize" => {
            json!({"protocolVersion":"2025-03-26","capabilities":{"tools":{}},"serverInfo":{"name":"trajectory-replay","version":"0.4"}})
        }
        "ping" => json!({}),
        "tools/list" => tools(),
        "tools/call" => {
            let args = &v["params"]["arguments"];
            let res = match v["params"]["name"].as_str() {
                Some("mcp_spawn_replay_sandbox") => open(s, r, args).await,
                Some("replay_tool_call") => response(s, r, args).await,
                _ => return Some(error(-32602, "Unknown tool")),
            };
            match res {
                Ok(value) => {
                    json!({"content":[{"type":"text","text":serde_json::to_string(&value).ok()?}],"isError":value.get("status").is_some_and(|s|s!="recorded")})
                }
                Err(e) => json!({"content":[{"type":"text","text":e.to_string()}],"isError":true}),
            }
        }
        _ => return Some(error(-32601, "Method not found")),
    };
    Some(json!({"jsonrpc":"2.0","id":id,"result":result}))
}
pub(super) async fn mcp(State(s): State<Server>, h: HeaderMap, Json(v): Json<Value>) -> Response {
    if let Some(origin) = h.get("origin")
        && !std::env::var("TRAJECTORY_MCP_ORIGIN")
            .ok()
            .is_some_and(|o| o.as_bytes() == origin.as_bytes())
    {
        return StatusCode::FORBIDDEN.into_response();
    }
    let Ok(r) = Reader::new(&h) else {
        return StatusCode::UNAUTHORIZED.into_response();
    };
    if let Value::Array(values) = v {
        if values.is_empty() {
            return StatusCode::BAD_REQUEST.into_response();
        }
        let mut replies = Vec::new();
        for v in values {
            if let Some(reply) = rpc(&s, &r, v).await {
                replies.push(reply)
            }
        }
        if replies.is_empty() {
            StatusCode::ACCEPTED.into_response()
        } else {
            Json(replies).into_response()
        }
    } else if let Some(reply) = rpc(&s, &r, v).await {
        Json(reply).into_response()
    } else {
        StatusCode::ACCEPTED.into_response()
    }
}
