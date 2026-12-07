//! I07 checks for sealed scalar B-trees over typed identifiers, time and measurements.
use anyhow::{Context, Result, ensure};
use arrow_array::{
    ArrayRef, Decimal128Array, Int32Array, Int64Array, RecordBatch, RecordBatchIterator,
    StringArray, TimestampNanosecondArray,
};
use datafusion::{
    common::ScalarValue,
    prelude::{Expr, col, lit},
};
use lance::{
    Dataset,
    dataset::optimize::{CompactionOptions, compact_files},
    index::DatasetIndexExt,
};
use lance_index::{IndexType, scalar::ScalarIndexParams};
use serde_json::{Value, json};
use std::sync::Arc;

const COLUMNS: [&str; 4] = ["external_id", "at", "latency_ns", "price"];
const BASE: i64 = 1_700_000_000_000_000_000;

// The corrected observation at ID 3 changes its promoted numeric value to text.
// The new observation at ID 6 supplies the numeric match in the uncovered tail.
fn rows(tail: bool) -> Result<impl arrow_array::RecordBatchReader + Send> {
    let records = if tail {
        vec![
            (3, "c", Some(1000), Some(1_000_000), None),
            (6, "f", Some(1000), Some(1_000_000), Some(101)),
        ]
    } else {
        vec![
            (1, "a", Some(0), None, Some(-1)),
            (2, "b", Some(999), Some(999_999), Some(100)),
            (3, "c", Some(1000), Some(1_000_000), Some(101)),
            (4, "d", Some(1001), Some(1_000_001), Some(102)),
            (5, "e", None, Some(2_000_000), None),
        ]
    };
    let batch = RecordBatch::try_from_iter([
        (
            "id",
            Arc::new(Int32Array::from_iter_values(records.iter().map(|r| r.0))) as ArrayRef,
        ),
        (
            "external_id",
            Arc::new(StringArray::from_iter_values(records.iter().map(|r| r.1))),
        ),
        (
            "at",
            Arc::new(
                TimestampNanosecondArray::from_iter(
                    records.iter().map(|r| r.2.map(|ns| BASE + ns)),
                )
                .with_timezone("UTC"),
            ),
        ),
        (
            "latency_ns",
            Arc::new(Int64Array::from_iter(records.iter().map(|r| r.3))),
        ),
        (
            "price",
            Arc::new(
                Decimal128Array::from_iter(records.iter().map(|r| r.4))
                    .with_precision_and_scale(12, 2)?,
            ),
        ),
        (
            "price_text",
            Arc::new(StringArray::from_iter(
                records.iter().map(|r| (tail && r.0 == 3).then_some("1.01")),
            )),
        ),
    ])?;
    let schema = batch.schema();
    Ok(RecordBatchIterator::new([Ok(batch)], schema))
}

async fn build(ds: &mut Dataset, replace: bool) -> Result<()> {
    for column in COLUMNS {
        ds.create_index(
            &[column],
            IndexType::BTree,
            Some(format!("{column}_btree")),
            &ScalarIndexParams::default(),
            replace,
        )
        .await?;
    }
    Ok(())
}

async fn check(ds: &Dataset, tail: bool) -> Result<Value> {
    let indices = ds.load_indices().await?;
    let mut fields = vec![];
    for name in COLUMNS {
        let field = ds.schema().field(name).context("missing trial field")?;
        let index = indices
            .iter()
            .find(|i| i.name == format!("{name}_btree"))
            .context("missing B-tree")?;
        ensure!(
            index.fields == [field.id],
            "index field ID differs from pinned schema for {name}"
        );
        let coverage = index
            .fragment_bitmap
            .as_ref()
            .context("missing fragment coverage")?;
        let missing: Vec<_> = ds
            .fragments()
            .iter()
            .map(|f| f.id)
            .filter(|id| !coverage.contains(*id as u32))
            .collect();
        fields.push(json!({"name":name,"field_id":field.id,"type":field.data_type().to_string(),"uncovered":missing}));
    }
    let timestamp = |ns| {
        lit(ScalarValue::TimestampNanosecond(
            Some(BASE + ns),
            Some("UTC".into()),
        ))
    };
    let cents = |value| lit(ScalarValue::Decimal128(Some(value), 12, 2));
    let at = col("at");
    let latency = col("latency_ns");
    let price = col("price");
    let middle = if tail { vec![3, 6] } else { vec![3] };
    let cases: [(&str, &str, Expr, Vec<i32>); 7] = [
        (
            "id_equal",
            "external_id",
            col("external_id").eq(lit("b")),
            vec![2],
        ),
        (
            "id_in",
            "external_id",
            col("external_id").in_list(vec![lit("a"), lit("f"), lit("missing")], false),
            if tail { vec![1, 6] } else { vec![1] },
        ),
        (
            "utc_nanosecond",
            "at",
            at.clone()
                .gt_eq(timestamp(1000))
                .and(at.lt(timestamp(1001))),
            middle.clone(),
        ),
        (
            "latency_nanosecond",
            "latency_ns",
            latency
                .clone()
                .gt(lit(999_999i64))
                .and(latency.lt_eq(lit(1_000_000i64))),
            middle,
        ),
        (
            "price_cents",
            "price",
            price
                .clone()
                .gt(cents(100))
                .and(price.clone().lt(cents(102))),
            if tail { vec![6] } else { vec![3] },
        ),
        (
            "negative_cent",
            "price",
            price.clone().eq(cents(-1)),
            vec![1],
        ),
        (
            "numeric_null",
            "price",
            price.is_null(),
            if tail { vec![3, 5] } else { vec![5] },
        ),
    ];
    let mut cases_run = vec![];
    for (name, column, predicate, expected) in cases {
        let mut paths = vec![];
        for indexed in [false, true] {
            let mut scan = ds.scan();
            scan.use_scalar_index(indexed)
                .use_stats(false)
                .filter_expr(predicate.clone())
                .project(&["id"])?;
            let batch = scan.try_into_batch().await?;
            let mut ids = batch
                .column(0)
                .as_any()
                .downcast_ref::<Int32Array>()
                .context("invalid row IDs")?
                .values()
                .to_vec();
            ids.sort_unstable();
            ensure!(
                ids == expected,
                "{name} at {}: {ids:?} vs {expected:?}",
                ds.version_id()
            );
            let plan = scan.analyze_plan().await?;
            ensure!(
                plan.contains("ScalarIndexQuery") == indexed
                    && (!indexed || plan.contains(&format!("{column}_btree"))),
                "{name} used an unexpected access path: {plan}"
            );
            paths.push(json!({"indexed":indexed,"ids":ids,"plan":plan}));
        }
        cases_run.push(json!({"name":name,"expected":expected,"paths":paths}));
    }
    Ok(json!({"version":ds.version_id(),"fields":fields,"cases":cases_run}))
}

#[tokio::main]
async fn main() -> Result<()> {
    let temp = tempfile::tempdir()?;
    let path = temp.path().join("promotions.lance");
    let mut ds = Dataset::write(rows(false)?, path.to_str().unwrap(), None).await?;
    build(&mut ds, false).await?;
    let original = ds.version_id();
    ds.delete("id = 3").await?;
    ds.append(rows(true)?, None).await?;
    let corrected = ds.version_id();
    let tail = check(&ds, true).await?;
    let last = ds
        .fragments()
        .last()
        .context("missing correction fragment")?
        .id;
    ensure!(
        tail["fields"]
            .as_array()
            .unwrap()
            .iter()
            .all(|field| field["uncovered"] == json!([last]))
    );
    let rewrite = compact_files(&mut ds, CompactionOptions::default(), None).await?;
    ensure!(rewrite.fragments_removed > 0);
    build(&mut ds, true).await?;
    let rebuilt = check(&ds, true).await?;
    ensure!(
        rebuilt["fields"]
            .as_array()
            .unwrap()
            .iter()
            .all(|field| field["uncovered"] == json!([]))
    );
    let old = check(&ds.checkout_version(original).await?, false).await?;
    let pinned = check(&ds.checkout_version(corrected).await?, true).await?;
    println!(
        "{}",
        json!({"index":"I07","tier":"sealed","original":old,"uncovered":tail,"pinned_after_rewrite":pinned,"rebuilt":rebuilt})
    );
    Ok(())
}
