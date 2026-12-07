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
use trajectory_trace::ordering::order_key;

fn upgrade_run_batch(scope: &Scope, batch: RecordBatch) -> Result<RecordBatch> {
    let strings = |name| {
        batch
            .column_by_name(name)
            .and_then(|a| a.as_any().downcast_ref::<StringArray>())
            .context("missing run identity")
    };
    let runs = strings("run_id")?;
    let statuses = strings("status")?;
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
            "tenant_id" => Arc::new(StringArray::from_iter_values(std::iter::repeat_n(
                scope.tenant.as_str(),
                batch.num_rows(),
            ))) as _,
            "start_order_key" | "status_order_key" => Arc::new(StringArray::from_iter_values(
                (0..batch.num_rows()).map(|i| {
                    let key = order_key(
                        scope,
                        starts.is_valid(i).then(|| starts.value(i)),
                        runs.value(i),
                        sources.value(i),
                        traces.value(i),
                    );
                    if field.name() == "status_order_key" {
                        format!(
                            "{}{key}",
                            trajectory_trace::ordering::component(statuses.value(i))
                        )
                    } else {
                        key
                    }
                }),
            )) as _,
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
                        "tenant_id" | "start_order_key" | "status_order_key"
                    )
                })
                .cloned()
                .collect::<Vec<_>>(),
        ));
        let mut decoder = arrow_json::ReaderBuilder::new(legacy.clone()).build_decoder()?;
        decoder.serialize(&[json!({"project_id":"ops","source_ns":"native","trace_id":"b","run_id":"tie",
            "status":"error","failed_attempts":0,"revision":7,"fact_digest":"abc","start_time":"1969-12-31T23:59:59.999999999Z"})])?;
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
        assert_eq!(
            rows[0]["start_order_key"],
            order_key(&scope, Some(-1), "tie", "native", "b")
        );
        let key = order_key(&scope, Some(-1), "tie", "native", "b");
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
        assert_eq!(rows[0]["batch_seq"], 8);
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
