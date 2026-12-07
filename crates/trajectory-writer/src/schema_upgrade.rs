use crate::{indexes, open, schema, write_params};
use anyhow::{Context, Result};
use arrow_array::{Array, RecordBatch, StringArray, TimestampNanosecondArray, new_null_array};
use datafusion::{
    common::DataFusionError,
    physical_plan::{SendableRecordBatchStream, stream::RecordBatchStreamAdapter},
};
use futures::StreamExt;
use lance::dataset::InsertBuilder;
use std::sync::Arc;
use trajectory_catalog::TableVersion;
use trajectory_model::{Scope, Storage};
use trajectory_trace::ordering::RunOrder;

fn upgrade_run_batch(scope: &Scope, batch: RecordBatch) -> Result<RecordBatch> {
    let strings = |name| {
        batch
            .column_by_name(name)
            .and_then(|a| a.as_any().downcast_ref::<StringArray>())
            .context("missing run identity")
    };
    let runs = strings("run_id")?;
    let statuses = strings("status")?;
    let parents = strings("parent_run_id")?;
    let sources = strings("source_ns")?;
    let traces = strings("trace_id")?;
    let starts = batch
        .column_by_name("start_time")
        .and_then(|a| a.as_any().downcast_ref::<TimestampNanosecondArray>())
        .context("missing run start time")?;
    let target = schema("runs");
    let mut columns = Vec::with_capacity(target.fields.len());
    for field in &target.fields {
        let column = match field.name().as_str() {
            trajectory_model::STREAM_WINDOW => stream_windows(&batch, "runs")?,
            "tenant_id" => Arc::new(StringArray::from_iter_values(std::iter::repeat_n(
                scope.tenant.as_str(),
                batch.num_rows(),
            ))) as _,
            "start_order_key" | "status_order_key" | "oldest_order_key" | "root_newest_key"
            | "root_oldest_key" => {
                Arc::new(StringArray::from_iter((0..batch.num_rows()).map(|i| {
                    let order = match field.name().as_str() {
                        "oldest_order_key" => RunOrder::Oldest,
                        "root_newest_key" => RunOrder::NewestRoots,
                        "root_oldest_key" => RunOrder::OldestRoots,
                        _ => RunOrder::Newest,
                    };
                    if order.roots() && parents.is_valid(i) {
                        return None;
                    }
                    let key = order.key(
                        scope,
                        starts.is_valid(i).then(|| starts.value(i)),
                        runs.value(i),
                        sources.value(i),
                        traces.value(i),
                    );
                    Some(if field.name() == "status_order_key" {
                        format!(
                            "{}{key}",
                            trajectory_trace::ordering::component(statuses.value(i))
                        )
                    } else {
                        key
                    })
                }))) as _
            }
            name => match batch.column_by_name(name) {
                Some(column) => column.clone(),
                None if field.is_nullable() => new_null_array(field.data_type(), batch.num_rows()),
                None => anyhow::bail!("missing required run column {name}"),
            },
        };
        columns.push(column);
    }
    Ok(RecordBatch::try_new(target, columns)?)
}

fn upgrade_event_batch(scope: &Scope, batch: RecordBatch) -> Result<RecordBatch> {
    let strings = |name| {
        batch
            .column_by_name(name)
            .and_then(|a| a.as_any().downcast_ref::<StringArray>())
            .context("missing event identity")
    };
    let sources = strings("source_ns")?;
    let traces = strings("trace_id")?;
    let events = strings("event_id")?;
    let keys = Arc::new(StringArray::from_iter_values((0..batch.num_rows()).map(
        |i| {
            crate::projection::identity_key(
                scope,
                sources.value(i),
                traces.value(i),
                events.value(i),
            )
        },
    )));
    let target = schema("events");
    let columns = target
        .fields
        .iter()
        .map(|field| {
            if field.name() == "identity_key" {
                Ok(keys.clone() as arrow_array::ArrayRef)
            } else if let Some(col) = batch.column_by_name(field.name()) {
                Ok(col.clone())
            } else if field.is_nullable() {
                Ok(new_null_array(field.data_type(), batch.num_rows()))
            } else {
                anyhow::bail!("missing required event column {}", field.name())
            }
        })
        .collect::<Result<Vec<_>>>()?;
    Ok(RecordBatch::try_new(target, columns)?)
}

fn stream_windows(batch: &RecordBatch, name: &str) -> Result<arrow_array::ArrayRef> {
    let ends = batch
        .column_by_name("end_time")
        .and_then(|a| a.as_any().downcast_ref::<TimestampNanosecondArray>())
        .context("missing completion time")?;
    let eligible = if name == "runs" {
        let starts = batch
            .column_by_name("start_time")
            .context("missing run start")?;
        (0..batch.num_rows())
            .map(|i| starts.is_valid(i))
            .collect::<Vec<_>>()
    } else {
        let kinds = batch
            .column_by_name("kind")
            .and_then(|a| a.as_any().downcast_ref::<StringArray>())
            .context("missing edge kind")?;
        kinds
            .iter()
            .map(|kind| kind == Some("attempt_of"))
            .collect()
    };
    Ok(Arc::new(arrow_array::Int64Array::from_iter(
        ends.iter().zip(eligible).map(|(end, eligible)| {
            end.filter(|_| eligible)
                .map(|ns| trajectory_model::five_minute_window(ns.div_euclid(1_000_000_000)))
        }),
    )))
}

fn extend_projection(name: &str, batch: RecordBatch) -> Result<RecordBatch> {
    let target = schema(name);
    let mut columns = Vec::with_capacity(target.fields.len());
    for field in &target.fields {
        let column = match batch.column_by_name(field.name()) {
            Some(column) => column.clone(),
            None if field.name() == trajectory_model::STREAM_WINDOW => {
                stream_windows(&batch, name)?
            }
            None if field.is_nullable() => new_null_array(field.data_type(), batch.num_rows()),
            None => anyhow::bail!("missing required projection column {}", field.name()),
        };
        columns.push(column);
    }
    Ok(RecordBatch::try_new(target, columns)?)
}

/// Upgrade a projection once from its pinned rows. Historical cuts keep
/// their original manifest and no journal bytes are needed for this migration.
pub(crate) async fn upgrade(
    name: &'static str,
    scope: &Scope,
    storage: &Storage,
    uri: String,
    table: &TableVersion,
) -> Result<Option<TableVersion>> {
    let pinned = open(storage, table).await?;
    let (marker, convert): (&str, fn(&Scope, RecordBatch) -> Result<RecordBatch>) = match name {
        "runs" => ("start_order_key", upgrade_run_batch),
        "events" => ("identity_key", upgrade_event_batch),
        trajectory_model::experiment::TABLE => ("value_text", |_, batch| {
            extend_projection(trajectory_model::experiment::TABLE, batch)
        }),
        "trace_edges" => ("to_key", |_, batch| extend_projection("trace_edges", batch)),
        _ => anyhow::bail!("unknown projection upgrade {name}"),
    };
    if pinned.schema().field(marker).is_some()
        && schema(name)
            .fields
            .iter()
            .all(|f| pinned.schema().field(f.name()).is_some())
    {
        return Ok(None);
    }
    let scope = scope.clone();
    let source = pinned.scan().try_into_stream().await?;
    let batches = source.map(move |batch| -> datafusion::common::Result<_> {
        convert(
            &scope,
            batch.map_err(|e| DataFusionError::External(Box::new(e)))?,
        )
        .map_err(|e| DataFusionError::External(e.into()))
    });
    let stream: SendableRecordBatchStream =
        Box::pin(RecordBatchStreamAdapter::new(schema(name), batches));
    let ds = InsertBuilder::new(uri.as_str())
        .with_params(&write_params(storage))
        .execute_stream(stream)
        .await?;
    let ds = indexes::index_columns(ds, crate::indexed_columns(name)).await?;
    Ok(Some(TableVersion {
        uri,
        version: ds.version_id(),
    }))
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow_array::RecordBatchIterator;
    use arrow_schema::Schema;
    use lance::Dataset;
    use serde_json::json;

    #[tokio::test]
    async fn upgrades_a_pinned_legacy_table_once() -> Result<()> {
        let dir = tempfile::tempdir()?;
        let path = |name| dir.path().join(name).to_str().unwrap().to_owned();
        let scope = Scope::parse("acme/ops")?;
        let storage = Storage::from_env();
        let legacy = Arc::new(Schema::new(
            schema("runs")
                .fields
                .iter()
                .filter(|f| {
                    !matches!(
                        f.name().as_str(),
                        "tenant_id"
                            | "start_order_key"
                            | "status_order_key"
                            | "oldest_order_key"
                            | "root_newest_key"
                            | "root_oldest_key"
                            | trajectory_model::STREAM_WINDOW
                    )
                })
                .cloned()
                .collect::<Vec<_>>(),
        ));
        let mut decoder = arrow_json::ReaderBuilder::new(legacy.clone()).build_decoder()?;
        decoder.serialize(&[json!({"project_id":"ops","source_ns":"native","trace_id":"b","run_id":"tie",
            "status":"error","failed_attempts":0,"revision":7,"fact_digest":"abc","start_time":"1969-12-31T23:59:59.999999999Z","end_time":"1969-12-31T23:59:59.999999999Z"})])?;
        let batch = decoder.flush()?.unwrap();
        let uri = path("legacy.lance");
        let old = Dataset::write(
            RecordBatchIterator::new([Ok(batch)], legacy),
            uri.as_str(),
            None,
        )
        .await?;
        let old = TableVersion {
            uri,
            version: old.version_id(),
        };
        let upgraded = upgrade("runs", &scope, &storage, path("new.lance"), &old)
            .await?
            .unwrap();
        let rows = crate::read_rows(&storage, &upgraded, &[], None).await?;
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0]["tenant_id"], "acme");
        assert_eq!(rows[0]["revision"], 7);
        assert_eq!(rows[0][trajectory_model::STREAM_WINDOW], -300);
        assert_eq!(
            rows[0]["start_order_key"],
            RunOrder::Newest.key(&scope, Some(-1), "tie", "native", "b")
        );
        assert_eq!(
            rows[0]["oldest_order_key"],
            RunOrder::Oldest.key(&scope, Some(-1), "tie", "native", "b")
        );
        assert_eq!(rows[0]["root_oldest_key"], rows[0]["oldest_order_key"]);
        assert_eq!(rows[0]["root_newest_key"], rows[0]["start_order_key"]);
        let key = RunOrder::Newest.key(&scope, Some(-1), "tie", "native", "b");
        assert_eq!(rows[0]["status_order_key"], format!("6572726f72!{key}"));
        assert!(
            open(&storage, &old)
                .await?
                .schema()
                .field("start_order_key")
                .is_none()
        );
        assert!(
            upgrade("runs", &scope, &storage, path("unused.lance"), &upgraded)
                .await?
                .is_none()
        );
        Ok(())
    }

    #[tokio::test]
    async fn upgrading_edges_preserves_old_endpoints_and_pins() -> Result<()> {
        let dir = tempfile::tempdir()?;
        let path = |s| dir.path().join(s).to_str().unwrap().to_string();
        let scope = Scope::parse("acme/red")?;
        let storage = Storage::from_env();
        let legacy = Arc::new(Schema::new(
            schema("trace_edges")
                .fields
                .iter()
                .filter(|field| {
                    matches!(
                        field.name().as_str(),
                        "project_id"
                            | "source_ns"
                            | "trace_id"
                            | "run_id"
                            | "kind"
                            | "from_id"
                            | "to_id"
                            | "start_time"
                            | "end_time"
                            | "status"
                            | "retry_of"
                    )
                })
                .cloned()
                .collect::<Vec<_>>(),
        ));
        let mut decoder = arrow_json::ReaderBuilder::new(legacy.clone()).build_decoder()?;
        decoder.serialize(&[
            json!({"project_id":"red","source_ns":"native","trace_id":"T","run_id":"child",
            "kind":"parent","from_id":"child","to_id":"parent"}),
            json!({"project_id":"red","source_ns":"native","trace_id":"T","run_id":"child",
            "kind":"attempt_of","from_id":"attempt","to_id":"child",
            "status":"error","end_time":"1969-12-31T23:59:59.999999999Z"}),
        ])?;
        let uri = path("old.lance");
        let ds = Dataset::write(
            RecordBatchIterator::new([Ok(decoder.flush()?.unwrap())], legacy),
            uri.as_str(),
            None,
        )
        .await?;
        let old = TableVersion {
            uri,
            version: ds.version_id(),
        };
        let new = upgrade("trace_edges", &scope, &storage, path("new.lance"), &old)
            .await?
            .unwrap();
        let old_edges = crate::read_rows(&storage, &old, &["from_id", "to_id"], None).await?;
        assert_eq!(
            old_edges,
            crate::read_rows(&storage, &new, &["from_id", "to_id"], None).await?
        );
        assert!(
            open(&storage, &old)
                .await?
                .schema()
                .field("to_key")
                .is_none()
        );
        let columns = [
            "from_id",
            "to_key",
            "to_id",
            trajectory_model::STREAM_WINDOW,
        ];
        let rows = crate::read_rows(&storage, &new, &columns, None).await?;
        let parent = rows.iter().find(|row| row["from_id"] == "child").unwrap();
        assert!(parent["to_key"].is_null());
        assert_eq!(parent["to_id"], "parent");
        assert!(parent[trajectory_model::STREAM_WINDOW].is_null());
        let attempt = rows.iter().find(|row| row["from_id"] == "attempt").unwrap();
        assert_eq!(attempt[trajectory_model::STREAM_WINDOW], -300);
        assert!(
            upgrade("trace_edges", &scope, &storage, path("unused.lance"), &new)
                .await?
                .is_none()
        );
        Ok(())
    }

    #[tokio::test]
    async fn upgrades_feedback_observations_without_rewriting_the_old_cut() -> Result<()> {
        let dir = tempfile::tempdir()?;
        let storage = Storage::from_env();
        let name = trajectory_model::experiment::TABLE;
        let fields = schema(name)
            .fields
            .iter()
            .filter(|f| !f.name().starts_with("value_"))
            .cloned()
            .collect::<Vec<_>>();
        let legacy = Arc::new(Schema::new(fields));
        let mut decoder = arrow_json::ReaderBuilder::new(legacy.clone()).build_decoder()?;
        decoder.serialize(
            &[json!({"project_id":"red","dataset_id":"D","example_id":"x",
            "kind":"feedback","identity_key":"old","batch_token":"token","incarnation":"uuid",
            "evidence_ref":"blob","revision":2,"partition":0,"batch_seq":1,"ordinal":3,
            "score":0.5,"removed":false})],
        )?;
        let old_uri = dir
            .path()
            .join("legacy.lance")
            .to_string_lossy()
            .into_owned();
        let batches = RecordBatchIterator::new([Ok(decoder.flush()?.unwrap())].into_iter(), legacy);
        let old = Dataset::write(batches, old_uri.as_str(), None).await?;
        let pin = TableVersion {
            uri: old_uri,
            version: old.version_id(),
        };
        let uri = dir.path().join("next.lance").to_string_lossy().into_owned();
        let next = upgrade(name, &Scope::parse("acme/red")?, &storage, uri, &pin)
            .await?
            .unwrap();
        let rows = crate::read_rows(&storage, &next, &[], None).await?;
        assert_eq!(rows[0]["score"], 0.5);
        assert_eq!(rows[0]["revision"], 2);
        assert!(rows[0]["value_bool"].is_null());
        assert!(
            open(&storage, &next)
                .await?
                .schema()
                .field("value_text")
                .is_some()
        );
        assert!(
            open(&storage, &pin)
                .await?
                .schema()
                .field("value_text")
                .is_none()
        );
        Ok(())
    }

    #[tokio::test]
    async fn upgrades_event_keys_without_changing_the_pinned_winner() -> Result<()> {
        let dir = tempfile::tempdir()?;
        let legacy_uri = dir.path().join("old.lance");
        let legacy = Arc::new(Schema::new(
            schema("events")
                .fields
                .iter()
                .filter(|f| f.name() != "identity_key")
                .cloned()
                .collect::<Vec<_>>(),
        ));
        let mut decoder = arrow_json::ReaderBuilder::new(legacy.clone()).build_decoder()?;
        decoder.serialize(&[
            json!({"project_id":"p","source_ns":"native","trace_id":"a!","event_id":"β",
            "run_id":"r","kind":"run.finished","revision":7,"event_time":"2026-01-01T00:00:00Z",
            "incarnation":"original","partition":1,"batch_seq":8,"ordinal":2}),
        ])?;
        let ds = Dataset::write(
            RecordBatchIterator::new([Ok(decoder.flush()?.unwrap())], legacy),
            legacy_uri.to_str().unwrap(),
            None,
        )
        .await?;
        let old = TableVersion {
            uri: legacy_uri.to_str().unwrap().into(),
            version: ds.version_id(),
        };
        let storage = Storage::from_env();
        let next = upgrade(
            "events",
            &Scope::parse("t/p")?,
            &storage,
            dir.path().join("new.lance").to_str().unwrap().into(),
            &old,
        )
        .await?
        .unwrap();
        let columns = [
            "identity_key",
            "revision",
            "partition",
            "batch_seq",
            "ordinal",
        ];
        let rows = crate::read_rows(&storage, &next, &columns, None).await?;
        assert_eq!(rows[0]["identity_key"], "74!70!6e6174697665!6121!ceb2!");
        assert_eq!(rows[0]["revision"], 7);
        assert_eq!(rows[0]["partition"], 1);
        assert_eq!(rows[0]["batch_seq"], 8);
        assert_eq!(rows[0]["ordinal"], 2);
        assert!(
            open(&storage, &old)
                .await?
                .schema()
                .field("identity_key")
                .is_none()
        );
        assert!(
            upgrade(
                "events",
                &Scope::parse("t/p")?,
                &storage,
                String::new(),
                &next
            )
            .await?
            .is_none()
        );
        Ok(())
    }
}
