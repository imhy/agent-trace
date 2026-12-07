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

fn upgrade_batch(scope: &Scope, batch: RecordBatch) -> Result<RecordBatch> {
    let strings = |name| {
        batch
            .column_by_name(name)
            .and_then(|a| a.as_any().downcast_ref::<StringArray>())
            .context("missing run identity")
    };
    let runs = strings("run_id")?;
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
            "start_order_key" => Arc::new(StringArray::from_iter_values((0..batch.num_rows()).map(
                |i| {
                    order_key(
                        scope,
                        starts.is_valid(i).then(|| starts.value(i)),
                        runs.value(i),
                        sources.value(i),
                        traces.value(i),
                    )
                },
            ))) as _,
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

/// Upgrade the run projection once from its pinned rows. Historical cuts keep
/// their original manifest and no journal bytes are needed for this migration.
pub(crate) async fn upgrade(
    scope: &Scope,
    storage: &Storage,
    uri: String,
    table: &TableVersion,
) -> Result<Option<TableVersion>> {
    let pinned = open(storage, table).await?;
    if pinned.schema().field("start_order_key").is_some() {
        return Ok(None);
    }
    let scope = scope.clone();
    let source = pinned.scan().try_into_stream().await?;
    let batches = source.map(move |batch| -> datafusion::common::Result<_> {
        upgrade_batch(
            &scope,
            batch.map_err(|e| DataFusionError::External(Box::new(e)))?,
        )
        .map_err(|e| DataFusionError::External(e.into()))
    });
    let stream: SendableRecordBatchStream =
        Box::pin(RecordBatchStreamAdapter::new(schema("runs"), batches));
    let ds = InsertBuilder::new(uri.as_str())
        .with_params(&write_params(storage))
        .execute_stream(stream)
        .await?;
    let ds = indexes::index_columns(ds, &["trace_id", "run_id", "start_order_key"]).await?;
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
                .filter(|f| !matches!(f.name().as_str(), "tenant_id" | "start_order_key"))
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
        let upgraded = upgrade(&scope, &storage, path("new.lance"), &old)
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
        assert!(
            open(&storage, &old)
                .await?
                .schema()
                .field("start_order_key")
                .is_none()
        );
        assert!(
            upgrade(&scope, &storage, path("unused.lance"), &upgraded)
                .await?
                .is_none()
        );
        Ok(())
    }
}
