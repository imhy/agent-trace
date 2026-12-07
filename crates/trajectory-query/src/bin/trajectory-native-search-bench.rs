//! Native Lance lexical index comparators on the benchmark's single string-leaf corpus.
use anyhow::{Context, Result, ensure};
use arrow_array::{Array, ArrayRef, RecordBatch, RecordBatchIterator, StringArray};
use lance::{Dataset, index::DatasetIndexExt};
use lance_index::{
    IndexType,
    scalar::{FullTextSearchQuery, InvertedIndexParams, ScalarIndexParams},
};
use serde::Deserialize;
use serde_json::json;
use std::{sync::Arc, time::Instant};

use std::alloc::{GlobalAlloc, Layout, System};
use std::sync::atomic::{AtomicU64, Ordering};
struct MeasuredAllocator;
static CALLS: AtomicU64 = AtomicU64::new(0);
static BYTES: AtomicU64 = AtomicU64::new(0);
unsafe impl GlobalAlloc for MeasuredAllocator {
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        CALLS.fetch_add(1, Ordering::Relaxed);
        BYTES.fetch_add(layout.size() as u64, Ordering::Relaxed);
        unsafe { System.alloc(layout) }
    }
    unsafe fn dealloc(&self, ptr: *mut u8, layout: Layout) {
        unsafe { System.dealloc(ptr, layout) }
    }
}
#[global_allocator]
static ALLOC: MeasuredAllocator = MeasuredAllocator;

#[derive(Deserialize)]
struct Corpus {
    documents: Vec<String>,
    queries: Vec<String>,
    repeats: usize,
}
#[tokio::main]
async fn main() -> Result<()> {
    let input = std::env::args()
        .nth(1)
        .context("expected corpus JSON filename")?;
    let corpus: Corpus = serde_json::from_slice(&std::fs::read(input)?)?;
    let mode = std::env::args().nth(2);
    if mode.as_deref() == Some("--json-kernel") {
        let path = vec!["output".to_owned()];
        let mut runs = vec![];
        let size: usize = corpus.documents.iter().map(String::len).sum();
        for literal in &corpus.queries {
            let expected: usize = corpus
                .documents
                .iter()
                .map(|doc| serde_json::from_str::<serde_json::Value>(doc))
                .collect::<Result<Vec<_>, _>>()?
                .iter()
                .filter(|doc| doc["output"].as_str().is_some_and(|s| s.contains(literal)))
                .count();
            for exhaustive in [true, false] {
                let mut counters = trajectory_query::search::Counters::default();
                let alloc = CALLS.load(Ordering::Relaxed);
                let bytes = BYTES.load(Ordering::Relaxed);
                let start = Instant::now();
                for _ in 0..corpus.repeats {
                    let hits = corpus
                        .documents
                        .iter()
                        .filter(|doc| {
                            trajectory_query::search::evaluate(
                                std::hint::black_box(doc.as_bytes()),
                                &path,
                                literal,
                                exhaustive,
                                false,
                                &mut counters,
                            )
                            .hit
                        })
                        .count();
                    ensure!(hits == expected, "incorrect JSON kernel result");
                }
                let seconds = start.elapsed().as_secs_f64();
                let calls = CALLS.load(Ordering::Relaxed) - alloc;
                let allocated = BYTES.load(Ordering::Relaxed) - bytes;
                runs.push(json!({"literal":literal,"mode":if exhaustive{"scalar"}else{"simd"},"bytes_per_thread_s":size as f64*corpus.repeats as f64/seconds,
                    "elapsed_s":seconds,"allocation_calls":calls,"allocated_bytes":allocated,"counts":counters}));
            }
        }
        println!(
            "{}",
            json!({"boundary":"single-thread decoder loop with allocation metering","queries":runs})
        );
        return Ok(());
    }
    ensure!(
        matches!(mode.as_deref(), None | Some("--ngram")),
        "unknown index comparator"
    );
    let ngram = mode.is_some();
    let mut leaves = Vec::new();
    for doc in &corpus.documents {
        let parsed: serde_json::Value = serde_json::from_str(doc)?;
        leaves.push(
            parsed["output"]
                .as_str()
                .context("expected a single string leaf")?
                .to_owned(),
        );
    }
    let ids = StringArray::from_iter_values((0..leaves.len()).map(|i| format!("r{i}")));
    let batch = RecordBatch::try_from_iter([
        ("id", Arc::new(ids) as ArrayRef),
        (
            "leaf",
            Arc::new(StringArray::from(leaves.clone())) as ArrayRef,
        ),
    ])?;
    let tmp = tempfile::tempdir()?;
    let path = tmp.path().join("index");
    let uri = path.to_str().context("invalid index path")?;
    let start = Instant::now();
    let schema = batch.schema();
    let mut ds =
        Dataset::write(RecordBatchIterator::new(vec![Ok(batch)], schema), uri, None).await?;
    if ngram {
        ds.create_index(
            &["leaf"],
            IndexType::NGram,
            Some("native_grams".into()),
            &ScalarIndexParams::new("ngram".into()),
            true,
        )
        .await?;
    } else {
        ds.create_index(
            &["leaf"],
            IndexType::Inverted,
            Some("native_terms".into()),
            &InvertedIndexParams::default(),
            true,
        )
        .await?;
    }
    let build = start.elapsed().as_secs_f64() * 1000.;
    drop(ds);
    let mut results = vec![];
    for literal in corpus.queries {
        let ds = Dataset::open(uri).await?;
        let mut expected: Vec<_> = leaves
            .iter()
            .enumerate()
            .filter(|(_, l)| l.contains(&literal))
            .map(|(i, _)| format!("r{i}"))
            .collect();
        expected.sort();
        let mut samples = vec![];
        let mut explain = String::new();
        for iteration in 0..=corpus.repeats {
            let start = Instant::now();
            let mut scan = ds.scan();
            scan.project(&["id", "leaf"])?;
            if ngram {
                use datafusion::functions::string::expr_fn::contains;
                use datafusion::prelude::{col, lit};
                scan.filter_expr(contains(col("leaf"), lit(literal.clone())));
            } else {
                scan.full_text_search(FullTextSearchQuery::new(literal.clone()))?;
            }
            let batch = scan.try_into_batch().await?;
            let column = |name| -> Result<&StringArray> {
                batch
                    .column_by_name(name)
                    .context("missing column")?
                    .as_any()
                    .downcast_ref()
                    .context("expected strings")
            };
            let ids = column("id")?;
            let docs = column("leaf")?;
            let mut actual: Vec<_> = (0..batch.num_rows())
                .filter(|i| docs.value(*i).contains(&literal))
                .map(|i| ids.value(i))
                .collect();
            actual.sort_unstable();
            ensure!(
                actual == expected,
                "native index differs from complete literal oracle"
            );
            samples.push(start.elapsed().as_secs_f64() * 1000.);
            if iteration == 0 {
                explain = scan.analyze_plan().await?;
                let operator = if ngram { "native_grams" } else { "MatchQuery" };
                ensure!(
                    explain.contains(operator),
                    "required index missing from {explain}"
                );
            }
        }
        results.push(json!({"literal":literal,"matches":expected.len(),"cold_ms":samples[0],"warm_ms":samples[1..],"plan":explain}));
    }
    println!(
        "{}",
        json!({"backend":if ngram { "Lance NGram index" } else { "Lance inverted index" },"boundary":"local dataset scan, residual and ordered IDs","build_ms":build,"queries":results})
    );
    Ok(())
}
