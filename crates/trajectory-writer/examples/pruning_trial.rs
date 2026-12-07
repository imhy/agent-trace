//! I05: compare sorted and shuffled zone maps with a twentieth winner in an uncovered fragment.
use anyhow::{Context, Result, ensure};
use arrow_array::{ArrayRef, Int32Array, RecordBatch, RecordBatchIterator, StringArray};
use lance::{
    Dataset,
    dataset::{
        WriteParams,
        optimize::{CompactionOptions, compact_files},
        scanner::ColumnOrdering,
    },
    index::DatasetIndexExt,
};
use lance_index::{
    IndexType,
    scalar::{BuiltinIndexType, ScalarIndexParams},
};
use serde_json::{Value, json};
use std::{sync::Arc, time::Instant};

fn batch(ids: Vec<i32>) -> Result<RecordBatch> {
    let starts = Int32Array::from_iter(ids.iter().map(|id| (*id >= 0).then_some(*id)));
    let status =
        StringArray::from_iter_values(ids.iter().map(|id| if *id > 50 { "ok" } else { "error" }));
    Ok(RecordBatch::try_from_iter([
        ("id", Arc::new(Int32Array::from(ids)) as ArrayRef),
        ("start", Arc::new(starts)),
        ("status", Arc::new(status)),
    ])?)
}

fn reader(batch: RecordBatch) -> impl arrow_array::RecordBatchReader + Send {
    let schema = batch.schema();
    RecordBatchIterator::new([Ok(batch)], schema)
}

async fn check(ds: &Dataset, tail: bool) -> Result<Value> {
    let mut queries = Vec::new();
    for (name, predicate, limit) in [
        (
            "latest",
            "status = 'error' AND start >= 0 AND start < 41",
            20,
        ),
        ("nulls", "start IS NULL", 3),
    ] {
        let reference: Vec<i32> = if name == "latest" {
            (0..=40)
                .rev()
                .filter(|id| tail || *id != 21)
                .take(20)
                .collect()
        } else if tail {
            vec![-2, -1]
        } else {
            vec![-1]
        };
        let mut plans = Vec::new();
        for indexed in [false, true] {
            // Suppress file-level statistics in both arms. For a fragment without
            // zone-map coverage the optimized arm must still evaluate the rows.
            let mut scan = ds.scan();
            scan.use_scalar_index(indexed)
                .use_stats(false)
                .filter(predicate)?
                .order_by(Some(vec![
                    ColumnOrdering::desc_nulls_last("start".into()),
                    ColumnOrdering::asc_nulls_last("id".into()),
                ]))?
                .limit(Some(limit), None)?
                .project(&["id", "start"])?;
            let start = Instant::now();
            let rows = scan.try_into_batch().await?;
            let elapsed_ms = start.elapsed().as_secs_f64() * 1000.0;
            let ids = rows
                .column(0)
                .as_any()
                .downcast_ref::<Int32Array>()
                .context("expected i32 IDs")?
                .values()
                .as_ref();
            ensure!(
                ids == reference,
                "{name} differs from the ledger: {ids:?} vs {reference:?}"
            );
            let plan = scan.analyze_plan().await?;
            ensure!(
                plan.contains("ScalarIndexQuery") == indexed,
                "unexpected index use: {plan}"
            );
            plans.push(json!({"indexed": indexed, "ids":ids,"elapsed_ms":elapsed_ms,"plan":plan}));
        }
        queries.push(json!({"query":name,"expected":reference,"paths":plans}));
    }
    let indices = ds.load_indices().await?;
    let index = indices
        .iter()
        .find(|i| i.name == "start_zone")
        .context("missing zone map")?;
    let coverage = index.fragment_bitmap.as_ref().context("missing coverage")?;
    let uncovered: Vec<_> = ds
        .fragments()
        .iter()
        .map(|f| f.id)
        .filter(|id| !coverage.contains(*id as u32))
        .collect();
    Ok(
        json!({"version":ds.version_id(),"fragments":ds.fragments().len(),"uncovered":uncovered,"queries":queries}),
    )
}

async fn layout(shuffled: bool) -> Result<Value> {
    let directory = tempfile::tempdir()?;
    let path = directory.path().join("runs.lance");
    let mut ids: Vec<_> = (-1..1024).filter(|id| *id != 21).collect();
    if shuffled {
        // A fixed multiplicative permutation scatters timestamps across fragments.
        ids.sort_by_key(|id| ((*id + 1) * 547) % 1031);
    }
    let mut ds = Dataset::write(
        reader(batch(ids)?),
        path.to_str().unwrap(),
        Some(WriteParams {
            max_rows_per_file: 128,
            max_rows_per_group: 128,
            ..Default::default()
        }),
    )
    .await?;
    let params = ScalarIndexParams::for_builtin(BuiltinIndexType::ZoneMap)
        .with_params(&json!({"use_seeds":false,"rows_per_zone":32}));
    ds.create_index(
        &["start"],
        IndexType::ZoneMap,
        Some("start_zone".into()),
        &params,
        false,
    )
    .await?;
    let old = ds.version_id();
    ds.append(reader(batch(vec![21, -2])?), None).await?;
    let unbounded = ds.version_id();
    let missing = check(&ds, true).await?;
    ensure!(missing["uncovered"] == json!([ds.fragments().last().context("missing tail")?.id]));
    let rewritten = compact_files(&mut ds, CompactionOptions::default(), None).await?;
    ensure!(
        rewritten.fragments_removed > 0,
        "expected a physical rewrite"
    );
    ds.create_index(
        &["start"],
        IndexType::ZoneMap,
        Some("start_zone".into()),
        &params,
        true,
    )
    .await?;
    let rebuilt = check(&ds, true).await?;
    ensure!(rebuilt["uncovered"] == json!([]));
    let historical = check(&ds.checkout_version(old).await?, false).await?;
    let pinned_tail = check(&ds.checkout_version(unbounded).await?, true).await?;
    ensure!(pinned_tail["uncovered"] == missing["uncovered"]);
    Ok(
        json!({"shuffled":shuffled,"historical":historical,"missing_bounds": missing,
              "pinned_tail_after_rewrite":pinned_tail,"rebuilt":rebuilt,"fragments_removed":rewritten.fragments_removed}),
    )
}

#[tokio::main]
async fn main() -> Result<()> {
    println!(
        "{}",
        json!({"index":"I05","tier":"sealed","zone_rows":32,"file_stats":false,
                          "sorted":layout(false).await?,"shuffled":layout(true).await?})
    );
    Ok(())
}
