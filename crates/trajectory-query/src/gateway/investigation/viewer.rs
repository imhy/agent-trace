use super::{Reader, Server};
use anyhow::{Result, ensure};
use arrow_array::{RecordBatch, StringArray};
use arrow_ipc::{
    CompressionType,
    writer::{IpcWriteOptions, StreamWriter},
};
use axum::{
    Json, Router,
    extract::State,
    http::{HeaderMap, StatusCode},
    response::{IntoResponse, Response},
    routing::{get, post},
};
use base64::{Engine, engine::general_purpose::URL_SAFE_NO_PAD};
use ring::{
    aead,
    rand::{SecureRandom, SystemRandom},
};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use sha2::{Digest, Sha256};
use std::sync::Arc;
use trajectory_trace::TraceRequest;

const COLUMNS: [&str; 12] = [
    "tenant_id",
    "project_id",
    "source_ns",
    "trace_id",
    "run_id",
    "kind",
    "id",
    "parent_id",
    "retry_of",
    "status",
    "start_time",
    "end_time",
];
#[derive(Deserialize)]
struct Request {
    scope: String,
    trace_id: String,
    release: Option<i64>,
    page_size: usize,
    compression: Option<String>,
    cursor: Option<String>,
}
#[derive(Serialize, Deserialize)]
struct Cursor {
    scope: String,
    trace: String,
    release: i64,
    policy: String,
    inner: String,
}

fn cipher(secret: &str) -> Result<aead::LessSafeKey> {
    aead::UnboundKey::new(&aead::AES_256_GCM, &Sha256::digest(secret))
        .map(aead::LessSafeKey::new)
        .map_err(|_| anyhow::anyhow!("invalid cursor key"))
}
fn seal(secret: &str, cursor: &Cursor) -> Result<String> {
    let mut nonce = [0u8; 12];
    SystemRandom::new()
        .fill(&mut nonce)
        .map_err(|_| anyhow::anyhow!("cursor nonce unavailable"))?;
    let mut data = serde_json::to_vec(cursor)?;
    cipher(secret)?
        .seal_in_place_append_tag(
            aead::Nonce::assume_unique_for_key(nonce),
            aead::Aad::from(b"arrow-page-v1"),
            &mut data,
        )
        .map_err(|_| anyhow::anyhow!("cursor encoding failed"))?;
    Ok(URL_SAFE_NO_PAD.encode([nonce.as_slice(), &data].concat()))
}
fn unseal(secret: &str, encoded: &str) -> Result<Cursor> {
    ensure!(
        encoded.len() <= crate::handles::MAX_HANDLE_BYTES * 2,
        "cursor too large"
    );
    let mut decoded = URL_SAFE_NO_PAD.decode(encoded)?;
    ensure!(decoded.len() >= 28, "invalid cursor");
    let (nonce, data) = decoded.split_at_mut(12);
    let valid = cipher(secret)?
        .open_in_place(
            aead::Nonce::try_assume_unique_for_key(nonce)
                .map_err(|_| anyhow::anyhow!("invalid nonce"))?,
            aead::Aad::from(b"arrow-page-v1"),
            data,
        )
        .map_err(|_| anyhow::anyhow!("invalid cursor"))?;
    Ok(serde_json::from_slice(valid)?)
}
async fn page(s: &Server, r: &Reader, mut req: Request) -> Result<Response> {
    let g = s.project(r, &req.scope)?;
    ensure!(
        (1..=256).contains(&req.page_size),
        "page_size outside 1..256"
    );
    let mut inner = None;
    if let Some(token) = req.cursor {
        let c = unseal(&s.key, &token)?;
        ensure!(
            c.scope == req.scope
                && c.trace == req.trace_id
                && c.policy == r.policy
                && req.release.is_none_or(|id| id == c.release),
            "revoked or mismatched cursor"
        );
        req.release = Some(c.release);
        inner = Some(c.inner);
    }
    let cut = g.pin(req.release).await?;
    let mut size = req.page_size;
    let (bytes, next, raw_len) = loop {
        let page = g
            .trace(TraceRequest {
                project: g.catalog.1.project.clone(),
                trace_id: req.trace_id.clone(),
                release: Some(crate::release_label(cut.id)),
                page_size: size,
                cursor: inner.clone(),
            })
            .await?;
        let visible: Vec<Value> = page
            .nodes
            .into_iter()
            .filter(|n| r.visible(&req.scope, &n["run_id"]))
            .map(|mut n| {
                if n["kind"] == "run" && !r.visible(&req.scope, &n["parent_id"]) {
                    n["parent_id"] = Value::Null;
                }
                n
            })
            .collect();
        if visible.is_empty() && page.next_cursor.is_some() {
            inner = page.next_cursor;
            continue;
        }
        let batch = RecordBatch::try_from_iter(COLUMNS.map(|name| {
            let column = StringArray::from_iter(visible.iter().map(|n| match name {
                "tenant_id" => Some(g.catalog.1.tenant.as_str()),
                "project_id" => Some(g.catalog.1.project.as_str()),
                _ => n[name].as_str(),
            }));
            (name, Arc::new(column) as arrow_array::ArrayRef)
        }))?;
        let mut bytes = Vec::new();
        {
            let mut writer = StreamWriter::try_new(&mut bytes, &batch.schema())?;
            writer.write(&batch)?;
            writer.finish()?;
        }
        let raw_len = bytes.len();
        if let Some(codec) = &req.compression {
            ensure!(codec == "lz4", "unsupported IPC compression");
            let options = IpcWriteOptions::default()
                .try_with_compression(Some(CompressionType::LZ4_FRAME))?;
            bytes.clear();
            let mut writer =
                StreamWriter::try_new_with_options(&mut bytes, &batch.schema(), options)?;
            writer.write(&batch)?;
            writer.finish()?;
        }
        if raw_len.max(bytes.len()) <= 1024 * 1024 {
            break (bytes, page.next_cursor, raw_len);
        }
        ensure!(size > 1, "single Arrow node exceeds the page byte grant");
        size = size.div_ceil(2);
    };
    let mut response = (
        [
            ("content-type", "application/vnd.apache.arrow.stream"),
            ("cache-control", "no-store"),
        ],
        bytes,
    )
        .into_response();
    response
        .headers_mut()
        .insert("x-ipc-raw-bytes", raw_len.to_string().parse()?);
    response
        .headers_mut()
        .insert("x-release", cut.id.to_string().parse()?);
    if let Some(inner) = next {
        response.headers_mut().insert(
            "x-next-cursor",
            seal(
                &s.key,
                &Cursor {
                    scope: req.scope,
                    trace: req.trace_id,
                    policy: r.policy.clone(),
                    release: cut.id,
                    inner,
                },
            )?
            .parse()?,
        );
    }
    Ok(response)
}
async fn arrow(State(s): State<Server>, h: HeaderMap, Json(req): Json<Request>) -> Response {
    let Ok(r) = Reader::new(&h) else {
        return StatusCode::UNAUTHORIZED.into_response();
    };
    match page(&s, &r, req).await {
        Ok(res) => res,
        Err(e) => (StatusCode::BAD_REQUEST, e.to_string()).into_response(),
    }
}
async fn wasm() -> Response {
    let path = trajectory_model::setting(
        "TRAJECTORY_VIEWER_WASM",
        "viewer/wasm/target/wasm32-unknown-unknown/release/trajectory_viewer.wasm",
    );
    match tokio::fs::read(path).await {
        Ok(bytes) => ([("content-type", "application/wasm")], bytes).into_response(),
        Err(_) => (
            StatusCode::SERVICE_UNAVAILABLE,
            "Build the viewer with make viewer-wasm",
        )
            .into_response(),
    }
}
pub(super) fn routes() -> Router<Server> {
    Router::new()
        .route("/v1/trace/arrow", post(arrow))
        .route(
            "/viewer",
            get(|| async {
                axum::response::Html(include_str!("../../../../../viewer/index.html"))
            }),
        )
        .route(
            "/viewer/style.css",
            get(|| async {
                (
                    [("content-type", "text/css")],
                    include_str!("../../../../../viewer/style.css"),
                )
            }),
        )
        .route(
            "/viewer/app.js",
            get(|| async {
                (
                    [("content-type", "text/javascript")],
                    include_str!("../../../../../viewer/app.js"),
                )
            }),
        )
        .route(
            "/viewer/gpu.js",
            get(|| async {
                (
                    [("content-type", "text/javascript")],
                    include_str!("../../../../../viewer/gpu.js"),
                )
            }),
        )
        .route("/viewer/viewer.wasm", get(wasm))
}
