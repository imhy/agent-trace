use anyhow::Result;
use axum::{
    Json, Router,
    body::Bytes,
    extract::{DefaultBodyLimit, Request, State},
    http::{HeaderMap, StatusCode, header},
    middleware::{self, Next},
    response::{IntoResponse, Response},
    routing::post,
};
use flate2::read::GzDecoder;
use prost::Message;
use sha2::{Digest, Sha256};
use std::{io::Read, sync::Arc};
use trajectory_adapters::{self as adapters, NATIVE, OTLP_JSON, OTLP_PROTO};
use trajectory_catalog::Catalog;
use trajectory_journal::{AdmissionError, Batch, Journal, SegmentJournal};
use trajectory_model::{Storage, database_url, setting};

const BYTE_LIMIT: usize = 2 * 1024 * 1024;
#[derive(Clone)]
struct App {
    journal: Arc<dyn Journal>,
    generation: [i64; 2],
    scope: String,
    payloads: trajectory_journal::payload::Payloads,
}

// OTLP uses google.rpc.Status on errors, in the same encoding as the request.
#[derive(Message, serde::Serialize)]
struct RpcStatus {
    #[prost(int32, tag = "1")]
    code: i32,
    #[prost(string, tag = "2")]
    message: String,
}

fn media_type(headers: &HeaderMap) -> &str {
    headers
        .get(header::CONTENT_TYPE)
        .and_then(|v| v.to_str().ok())
        .and_then(|v| v.split(';').next())
        .unwrap_or("")
        .trim()
}

fn otlp_error(media: &str, http: StatusCode, code: i32, message: impl Into<String>) -> Response {
    let body = RpcStatus {
        code,
        message: message.into(),
    };
    if media == "application/x-protobuf" {
        (
            http,
            [(header::CONTENT_TYPE, "application/x-protobuf")],
            body.encode_to_vec(),
        )
            .into_response()
    } else {
        (http, Json(body)).into_response()
    }
}

async fn authorize(State(app): State<App>, request: Request, next: Next) -> Response {
    let authorized = request
        .headers()
        .get(header::AUTHORIZATION)
        .and_then(|v| v.to_str().ok())
        .and_then(|s| s.strip_prefix("Bearer "))
        .and_then(|token| trajectory_model::policy::grants(token).ok())
        .and_then(|g| g.get(&app.scope).map(|p| p.write))
        .unwrap_or(false);
    if !authorized {
        if request.uri().path() == "/v1/traces" {
            return otlp_error(
                media_type(request.headers()),
                StatusCode::UNAUTHORIZED,
                16,
                "invalid bearer token",
            );
        }
        return StatusCode::UNAUTHORIZED.into_response();
    }
    next.run(request).await
}

fn admission_error(err: anyhow::Error) -> Response {
    match err.downcast_ref::<AdmissionError>() {
        Some(AdmissionError::Conflict) => {
            (StatusCode::CONFLICT, "batch token conflict").into_response()
        }
        _ => {
            eprintln!("journal append: {err:#}");
            (StatusCode::SERVICE_UNAVAILABLE, "journal unavailable").into_response()
        }
    }
}

async fn native(State(app): State<App>, body: Bytes) -> Response {
    let batch = match adapters::native(&body) {
        Ok(batch) => batch,
        Err(e) => return (StatusCode::BAD_REQUEST, e.to_string()).into_response(),
    };
    if batch
        .events
        .iter()
        .any(|e| e.attributes.payload_ref.is_some())
    {
        return (
            StatusCode::BAD_REQUEST,
            "managed reference must be admitted with its payload",
        )
            .into_response();
    }
    let generation = app.generation[batch.partition as usize];
    let input = Batch {
        protocol: NATIVE.into(),
        token: batch.batch_token,
        partition: batch.partition,
        count: batch.events.len() as i32,
        body,
    };
    match app.journal.append(input, generation).await {
        Ok(receipt) => Json(receipt).into_response(),
        Err(e) => admission_error(e),
    }
}

async fn experiment(State(app): State<App>, body: Bytes) -> Response {
    let batch = match trajectory_model::experiment::parse(&body) {
        Ok(batch) => batch,
        Err(e) => return (StatusCode::BAD_REQUEST, e.to_string()).into_response(),
    };
    let generation = app.generation[batch.partition as usize];
    let input = Batch {
        protocol: trajectory_model::experiment::PROTOCOL.into(),
        token: batch.batch_token,
        partition: batch.partition,
        count: batch.observations.len() as i32,
        body,
    };
    match app.journal.append(input, generation).await {
        Ok(receipt) => Json(receipt).into_response(),
        Err(e) => admission_error(e),
    }
}

async fn otlp(
    State(app): State<App>,
    headers: HeaderMap,
    body: Result<Bytes, axum::extract::rejection::BytesRejection>,
) -> Response {
    let content_type = media_type(&headers);
    let body = match body {
        Ok(bytes) => bytes,
        Err(e) => return otlp_error(content_type, e.status(), 8, e.body_text()),
    };
    let protocol = match content_type {
        "application/json" => OTLP_JSON,
        "application/x-protobuf" => OTLP_PROTO,
        _ => {
            return otlp_error(
                content_type,
                StatusCode::UNSUPPORTED_MEDIA_TYPE,
                3,
                "unsupported OTLP encoding",
            );
        }
    };
    let body = match headers.get(header::CONTENT_ENCODING).map(|v| v.as_bytes()) {
        None | Some(b"identity") => body,
        Some(b"gzip") => {
            let mut decoded = Vec::new();
            match GzDecoder::new(&body[..])
                .take(BYTE_LIMIT as u64 + 1)
                .read_to_end(&mut decoded)
            {
                Ok(n) if n <= BYTE_LIMIT => Bytes::from(decoded),
                Ok(_) => {
                    return otlp_error(
                        content_type,
                        StatusCode::PAYLOAD_TOO_LARGE,
                        8,
                        "decompressed payload exceeds 2 MiB",
                    );
                }
                Err(_) => {
                    return otlp_error(
                        content_type,
                        StatusCode::BAD_REQUEST,
                        3,
                        "invalid gzip body",
                    );
                }
            }
        }
        _ => {
            return otlp_error(
                content_type,
                StatusCode::UNSUPPORTED_MEDIA_TYPE,
                3,
                "unsupported OTLP encoding",
            );
        }
    };
    let events = match adapters::events(protocol, &body) {
        Ok(events) => events,
        Err(e) => return otlp_error(content_type, StatusCode::BAD_REQUEST, 3, e.to_string()),
    };
    if !events.is_empty() {
        let digest = Sha256::digest(&body);
        let partition = i16::from(digest[0] % 2);
        let batch = Batch {
            protocol: protocol.into(),
            token: hex::encode(digest),
            partition,
            count: events.len() as i32,
            body,
        };
        if let Err(e) = app
            .journal
            .append(batch, app.generation[partition as usize])
            .await
        {
            eprintln!("OTLP journal append: {e:#}");
            return otlp_error(
                content_type,
                StatusCode::SERVICE_UNAVAILABLE,
                14,
                "journal unavailable",
            );
        }
    }
    // The OTLP success message has no fields. Keep native receipts in the catalog.
    (
        [(header::CONTENT_TYPE, content_type)],
        if protocol == OTLP_JSON { "{}" } else { "" },
    )
        .into_response()
}

#[derive(serde::Deserialize)]
#[serde(deny_unknown_fields)]
struct ManagedBatch {
    batch: serde_json::Value,
    descriptor: trajectory_journal::payload::Descriptor,
    body: String,
    recorded_call: Option<RecordedCall>,
}
#[derive(serde::Deserialize)]
#[serde(deny_unknown_fields)]
struct RecordedCall {
    id: String,
    arguments: serde_json::Value,
}

async fn managed(State(app): State<App>, body: Bytes) -> Response {
    use base64::Engine;
    let input = async {
        let request: ManagedBatch = serde_json::from_slice(&body)?;
        let mut parsed = adapters::native(&serde_json::to_vec(&request.batch)?)?;
        anyhow::ensure!(
            parsed.events.len() == 1 && parsed.events[0].attributes.payload_ref.is_none(),
            "expected one unbound event"
        );
        let event = &mut parsed.events[0];
        anyhow::ensure!(
            event.attributes.document.is_none(),
            "send managed content in the governed body"
        );
        if let Some(call) = request.recorded_call {
            anyhow::ensure!(
                event.kind == "tool.finished"
                    && request.descriptor.kind == "tool_result"
                    && !call.id.is_empty()
                    && call.id.len() <= 256,
                "invalid recorded tool result"
            );
            let digest = trajectory_model::argument_digest(&call.arguments)?;
            let document =
                serde_json::json!({"recorded_call":{"id":call.id,"argument_digest":digest}});
            event.attributes.document = Some(serde_json::to_string(&document)?);
        }
        let raw = base64::engine::general_purpose::STANDARD.decode(request.body)?;
        let reference = app.payloads.store(&request.descriptor, &raw).await?;
        event.attributes.payload_ref = Some(reference);
        let mut batch = serde_json::to_value(&parsed)?;
        batch["request_digest"] = hex::encode(Sha256::digest(&body)).into();
        trajectory_model::crash_checkpoint("after-payload-staging");
        Ok::<_, anyhow::Error>(Batch {
            protocol: NATIVE.into(),
            token: parsed.batch_token,
            partition: parsed.partition,
            count: 1,
            body: serde_json::to_vec(&batch)?.into(),
        })
    }
    .await;
    match input {
        Ok(b) => {
            let generation = app.generation[b.partition as usize];
            match app.journal.append(b, generation).await {
                Ok(receipt) => Json(receipt).into_response(),
                Err(e) => admission_error(e),
            }
        }
        Err(e) => (StatusCode::BAD_REQUEST, e.to_string()).into_response(),
    }
}

#[tokio::main]
async fn main() -> Result<()> {
    let catalog = Catalog::connect(&database_url()).await?;
    let scope = catalog.1.name();
    let payloads =
        trajectory_journal::payload::Payloads::new(catalog.clone(), &Storage::from_env()).await?;
    let journal = SegmentJournal::new(catalog, &Storage::from_env())?;
    let listener =
        tokio::net::TcpListener::bind(setting("TRAJECTORY_INGEST_ADDR", "127.0.0.1:4318")).await?;
    let app = App {
        generation: [journal.fence(0).await?, journal.fence(1).await?],
        scope,
        payloads,
        journal: Arc::new(journal),
    };
    let router = Router::new()
        .route("/v1/batches", post(native))
        .route("/v1/experiment-batches", post(experiment))
        .route("/v1/payload-batches", post(managed))
        .route("/v1/traces", post(otlp))
        .layer(DefaultBodyLimit::max(BYTE_LIMIT))
        .layer(middleware::from_fn_with_state(app.clone(), authorize))
        .with_state(app);
    axum::serve(listener, router).await?;
    Ok(())
}
