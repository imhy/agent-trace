//! Pinned event-to-payload membership. Domain identifiers are opaque and key
//! custody is consulted on each delivery, including reads from historical cuts.
use super::{changes, read_rows, schema, seal};
use anyhow::{Context, Result};
use arrow_schema::{DataType, Field, Schema};
use datafusion::prelude::{Expr, col, lit};
use serde_json::{Map, Value};
use std::{collections::BTreeSet, sync::Arc};
use trajectory_catalog::{Catalog, TableVersion, Tables};
use trajectory_model::{PAYLOAD_BINDINGS, Storage};
use trajectory_trace::ordering::endpoint_key;

const FIELDS: &[&str] = &[
    "project_id",
    "source_ns",
    "trace_id",
    "run_id",
    "attempt_id",
    "event_id",
    "identity_key",
    "payload_ref",
    "revision",
];

pub(super) fn binding_schema() -> Arc<Schema> {
    let events = schema("events");
    let mut fields: Vec<_> = FIELDS
        .iter()
        .map(|name| events.field_with_name(name).unwrap().clone())
        .collect();
    fields.push(Field::new("run_key", DataType::Utf8, false));
    fields.push(Field::new("domain_id", DataType::Utf8, false));
    Arc::new(Schema::new(fields))
}

async fn bindings(catalog: &Catalog, events: &[Value]) -> Result<Vec<Value>> {
    let bound: Vec<_> = events
        .iter()
        .filter(|e| e["payload_ref"].is_string())
        .collect();
    if bound.is_empty() {
        return Ok(Vec::new());
    }
    let refs = bound
        .iter()
        .map(|row| row["payload_ref"].as_str().unwrap())
        .collect::<BTreeSet<_>>();
    let domains = trajectory_journal::payload::manifest_domains(
        catalog,
        refs.into_iter().map(str::to_owned).collect(),
    )
    .await?;
    let scope = catalog.1.name();
    bound
        .into_iter()
        .map(|event| {
            let text = |field: &str| {
                event[field]
                    .as_str()
                    .with_context(|| format!("missing payload {field}"))
            };
            let mut row: Map<_, _> = FIELDS
                .iter()
                .filter(|field| !event[**field].is_null())
                .map(|field| (field.to_string(), event[*field].clone()))
                .collect();
            row.insert(
                "domain_id".into(),
                Value::String(
                    domains
                        .get(text("payload_ref")?)
                        .context("missing durable payload manifest")?
                        .clone(),
                ),
            );
            row.insert(
                "run_key".into(),
                Value::String(endpoint_key(
                    &scope,
                    text("source_ns")?,
                    text("trace_id")?,
                    text("run_id")?,
                    None,
                )),
            );
            Ok(Value::Object(row))
        })
        .collect()
}

pub(super) async fn delta(
    catalog: &Catalog,
    storage: &Storage,
    table: Option<&TableVersion>,
    old: &[Value],
    events: &[Value],
) -> Result<(Option<Expr>, Vec<Value>)> {
    let mut prior = Vec::new();
    if let Some(table) = table {
        let keys = old
            .iter()
            .filter(|e| e["payload_ref"].is_string())
            .map(|e| {
                e["identity_key"]
                    .as_str()
                    .context("missing bound event identity")
            })
            .collect::<Result<Vec<_>>>()?;
        for chunk in keys.chunks(512) {
            let filter =
                col("identity_key").in_list(chunk.iter().map(|key| lit(*key)).collect(), false);
            prior.extend(read_rows(storage, table, &[], Some(filter)).await?);
        }
    }
    changes(
        prior,
        bindings(catalog, events).await?,
        &["identity_key"],
        &[],
    )
}

pub(super) async fn bootstrap(
    catalog: &Catalog,
    storage: &Storage,
    root: &str,
    manifest: &mut Tables,
) -> Result<()> {
    if !manifest.contains_key(PAYLOAD_BINDINGS) {
        let events = read_rows(
            storage,
            &manifest["events"],
            FIELDS,
            Some(col("payload_ref").is_not_null()),
        )
        .await?;
        let rows = bindings(catalog, &events).await?;
        let uri = format!("s3://{}/{root}/{PAYLOAD_BINDINGS}.lance", storage.bucket);
        manifest.insert(
            PAYLOAD_BINDINGS.into(),
            seal(storage, &uri, PAYLOAD_BINDINGS, None, None, rows).await?,
        );
    }
    Ok(())
}
