//! Additive run contributions retain their dimensions and revision for scoped reaggregation.
use super::{read_rows, seal};
use anyhow::{Context, Result};
use arrow_schema::{DataType, Field, Schema};
use chrono::{DateTime, Utc};
use serde_json::{Value, json};
use std::{collections::BTreeMap, sync::Arc};
use trajectory_catalog::Tables;
use trajectory_model::{CONTRIBUTIONS, Storage};

pub const FIELDS: &[&str] = &[
    "project_id",
    "source_ns",
    "trace_id",
    "run_id",
    "parent_run_id",
    "start_time",
    "end_time",
    "status",
    "revision",
    "thread_id",
    "turn_id",
    "user_id",
    "cost_units",
    "cost_currency",
    "cost_scale",
    "total_tokens",
];

pub(super) fn schema() -> Arc<Schema> {
    let runs = super::schema("runs");
    let mut fields: Vec<_> = FIELDS
        .iter()
        .map(|name| runs.field_with_name(name).unwrap().clone())
        .collect();
    fields.extend(
        ["window_epoch_s", "duration_ns"].map(|name| Field::new(name, DataType::Int64, true)),
    );
    Arc::new(Schema::new(fields))
}

pub fn rows(runs: &[Value]) -> Result<Vec<Value>> {
    runs.iter()
        .map(|run| {
            let mut row = Value::Object(
                FIELDS
                    .iter()
                    .filter(|k| !run[**k].is_null())
                    .map(|k| (k.to_string(), run[*k].clone()))
                    .collect(),
            );
            let instant = |k: &str| -> Result<Option<DateTime<Utc>>> {
                run[k]
                    .as_str()
                    .map(|s| s.parse().context("invalid contribution time"))
                    .transpose()
            };
            if let Some(start) = instant("start_time")? {
                row["window_epoch_s"] = json!(start.timestamp().div_euclid(300) * 300);
                if let Some(end) = instant("end_time")?
                    && end >= start
                {
                    row["duration_ns"] = json!((end - start).num_nanoseconds());
                }
            }
            Ok(row)
        })
        .collect()
}

pub(super) async fn bootstrap(storage: &Storage, root: &str, manifest: &mut Tables) -> Result<()> {
    let runs = read_rows(storage, &manifest["runs"], FIELDS, None).await?;
    let uri = format!("s3://{}/{root}/{CONTRIBUTIONS}.lance", storage.bucket);
    let table = seal(storage, &uri, CONTRIBUTIONS, None, None, rows(&runs)?).await?;
    manifest.insert(CONTRIBUTIONS.to_owned(), table);
    Ok(())
}

#[derive(Default)]
pub(super) struct Usage {
    tokens: u128,
    token_samples: usize,
    costs: BTreeMap<(String, u64), i128>,
    cost_samples: usize,
}

impl Usage {
    pub fn fields() -> Vec<Field> {
        use DataType::{List, Struct, UInt64, Utf8};
        let costs = Struct(
            [
                Field::new("currency", Utf8, false),
                Field::new("scale", UInt64, false),
                Field::new("units", Utf8, false),
            ]
            .into_iter()
            .collect(),
        );
        vec![
            Field::new("tokens", Utf8, false),
            Field::new("token_samples", UInt64, false),
            Field::new(
                "amounts",
                List(Arc::new(Field::new("item", costs, false))),
                false,
            ),
            Field::new("cost_samples", UInt64, false),
        ]
    }

    pub fn add(&mut self, row: &Value) {
        if let Some(n) = row["total_tokens"].as_u64() {
            self.tokens += u128::from(n);
            self.token_samples += 1;
        }
        if let (Some(n), Some(scale), Some(currency)) = (
            row["cost_units"].as_i64(),
            row["cost_scale"].as_u64(),
            row["cost_currency"].as_str(),
        ) {
            *self.costs.entry((currency.to_owned(), scale)).or_default() += i128::from(n);
            self.cost_samples += 1;
        }
    }

    pub fn write(self, row: &mut Value) {
        let amounts: Vec<_> = self.costs.into_iter().map(|((currency, scale), units)| {
            json!({"currency": currency, "scale": scale, "units": units.to_string()})
        }).collect();
        row["tokens"] = json!(self.tokens.to_string());
        row["token_samples"] = json!(self.token_samples);
        row["amounts"] = json!(amounts);
        row["cost_samples"] = json!(self.cost_samples);
    }
}
