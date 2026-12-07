//! Validate and normalize the two Stage B wire formats, preserving raw bytes in the journal.
use anyhow::{Context, Result, bail, ensure};
use chrono::{DateTime, Utc};
use opentelemetry_proto::tonic::collector::trace::v1::ExportTraceServiceRequest;
use prost::Message;
use trajectory_model::{Event, NativeBatch};

pub const NATIVE: &str = "native";
pub const OTLP_JSON: &str = "otlp-json";
pub const OTLP_PROTO: &str = "otlp-proto";

// RawValue preserves oversized number lexemes. Keep the previous serde_json
// nesting bound for the recursive consumers of admitted documents.
fn validate_document(raw: &str) -> Result<()> {
    serde_json::from_str::<&serde_json::value::RawValue>(raw)
        .context("invalid searchable JSON document")?;
    let mut depth = 0;
    let mut quoted = false;
    let mut bytes = raw.bytes();
    while let Some(byte) = bytes.next() {
        match byte {
            b'\\' if quoted => {
                bytes.next();
            }
            b'"' => quoted = !quoted,
            b'{' | b'[' if !quoted => {
                depth += 1;
                ensure!(depth < 128, "searchable JSON nesting limit exceeded");
            }
            b'}' | b']' if !quoted => depth -= 1,
            _ => (),
        }
    }
    Ok(())
}

pub fn native(bytes: &[u8]) -> Result<NativeBatch> {
    let batch: NativeBatch = serde_json::from_slice(bytes)?;
    ensure!(
        !batch.batch_token.is_empty()
            && batch.batch_token.len() <= 256
            && !batch.batch_token.contains('\0'),
        "invalid batch_token"
    );
    ensure!(
        (0..2).contains(&batch.partition),
        "partition must be 0 or 1"
    );
    ensure!(!batch.events.is_empty(), "empty native batch");
    for e in &batch.events {
        ensure!(
            e.event_time.timestamp_nanos_opt().is_some(),
            "event time outside Arrow nanosecond range"
        );
        ensure!(
            !e.trace_id.is_empty() && !e.run_id.is_empty() && !e.event_id.is_empty(),
            "empty event identity"
        );
        for link in &e.links {
            if let Some(scope) = &link.scope {
                trajectory_model::Scope::parse(scope)?;
            }
            ensure!(
                !link.trace_id.is_empty()
                    && !link.run_id.is_empty()
                    && link.source_ns.as_ref().is_none_or(|s| !s.is_empty())
                    && link.attempt_id.as_ref().is_none_or(|s| !s.is_empty()),
                "empty linked endpoint"
            );
        }
        let a = &e.attributes;
        for id in [&a.turn_id, &a.user_id].into_iter().flatten() {
            ensure!(!id.is_empty(), "empty observability identity");
        }
        if let Some(messages) = &a.messages {
            let mut ids = std::collections::BTreeSet::new();
            for msg in messages {
                ensure!(
                    !msg.id.is_empty() && !msg.role.is_empty() && ids.insert(&msg.id),
                    "invalid or repeated run message"
                );
                ensure!(
                    msg.content_path.as_ref().is_none_or(|p| !p.is_empty()),
                    "empty message content path"
                );
            }
        }
        if let Some(raw) = &a.document {
            validate_document(raw)?;
        }
        match (&a.cost_units, &a.cost_currency, a.cost_scale) {
            (None, None, None) => (),
            (Some(_), Some(currency), Some(scale))
                if scale <= 18
                    && currency.len() == 3
                    && currency.bytes().all(|c| c.is_ascii_uppercase()) =>
            {
                ()
            }
            _ => bail!("expected exact cost units, currency and scale"),
        }
        match e.kind.as_str() {
            "tool.started" | "tool.finished" => ensure!(
                e.attempt_id.as_ref().is_some_and(|s| !s.is_empty()),
                "tool event needs an attempt_id"
            ),
            "run.started" | "run.finished" => {
                ensure!(e.attempt_id.is_none(), "run event cannot name an attempt")
            }
            _ => bail!("unsupported event kind"),
        }
        if e.kind.ends_with(".finished") {
            ensure!(
                e.status.as_ref().is_some_and(|s| !s.is_empty()),
                "finished event needs status"
            );
        }
    }
    Ok(batch)
}

fn instant(ns: u64) -> Result<DateTime<Utc>> {
    ensure!(
        ns <= i64::MAX as u64,
        "span time outside Arrow nanosecond range"
    );
    DateTime::from_timestamp((ns / 1_000_000_000) as i64, (ns % 1_000_000_000) as u32)
        .context("invalid span timestamp")
}

pub fn events(protocol: &str, bytes: &[u8]) -> Result<Vec<Event>> {
    let request: ExportTraceServiceRequest = match protocol {
        NATIVE => return Ok(native(bytes)?.events),
        OTLP_PROTO => ExportTraceServiceRequest::decode(bytes)?,
        OTLP_JSON => serde_json::from_slice(bytes)?,
        _ => bail!("unknown wire format"),
    };
    let mut events = Vec::new();
    for span in request
        .resource_spans
        .into_iter()
        .flat_map(|r| r.scope_spans)
        .flat_map(|s| s.spans)
    {
        ensure!(
            span.trace_id.len() == 16 && span.trace_id.iter().any(|b| *b != 0),
            "invalid OTLP trace ID"
        );
        ensure!(
            span.span_id.len() == 8 && span.span_id.iter().any(|b| *b != 0),
            "invalid OTLP span ID"
        );
        ensure!(
            span.parent_span_id.is_empty() || span.parent_span_id.len() == 8,
            "invalid OTLP parent ID"
        );
        ensure!(
            span.end_time_unix_nano > 0 && span.end_time_unix_nano >= span.start_time_unix_nano,
            "invalid span interval"
        );
        let run = hex::encode(span.span_id);
        let mut e = Event {
            trace_id: hex::encode(span.trace_id),
            run_id: run.clone(),
            event_id: format!("{run}/start"),
            kind: "run.started".into(),
            event_time: instant(span.start_time_unix_nano)?,
            revision: 0,
            attributes: Default::default(),
            links: Vec::new(),
            attempt_id: None,
            retry_of: None,
            status: None,
            parent_run_id: span
                .parent_span_id
                .iter()
                .any(|b| *b != 0)
                .then(|| hex::encode(span.parent_span_id)),
        };
        if span.start_time_unix_nano != 0 {
            events.push(e.clone());
        }
        e.event_id = format!("{run}/end");
        e.kind = "run.finished".into();
        e.event_time = instant(span.end_time_unix_nano)?;
        e.status = Some(
            match span.status.map(|s| s.code).unwrap_or_default() {
                2 => "error",
                1 => "ok",
                _ => "unset",
            }
            .into(),
        );
        for link in span.links {
            ensure!(
                link.trace_id.len() == 16
                    && link.trace_id.iter().any(|b| *b != 0)
                    && link.span_id.len() == 8
                    && link.span_id.iter().any(|b| *b != 0),
                "invalid OTLP linked span identity"
            );
            e.links.push(trajectory_model::TraceLink {
                kind: trajectory_model::LinkKind::Link,
                scope: None,
                source_ns: None,
                trace_id: hex::encode(link.trace_id),
                run_id: hex::encode(link.span_id),
                attempt_id: None,
            });
        }
        events.push(e);
    }
    Ok(events)
}
