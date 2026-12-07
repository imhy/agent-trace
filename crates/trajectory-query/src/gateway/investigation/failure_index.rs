//! Content-addressed Lance index of authorized, normalized failure embeddings.
use anyhow::{Context, Result, ensure};
use arrow_array::{
    Array, ArrayRef, FixedSizeListArray, Float32Array, RecordBatch, RecordBatchIterator,
    UInt32Array, types::Float32Type,
};
use datafusion::arrow::datatypes::{DataType, Field, Schema};
use datafusion::prelude::{col, lit};
use lance::{
    Dataset,
    index::{DatasetIndexExt, vector::VectorIndexParams},
};
use lance_index::{
    IndexType,
    vector::{hnsw::builder::HnswBuildParams, ivf::IvfBuildParams, sq::builder::SQBuildParams},
};
use lance_linalg::distance::MetricType;
use serde_json::Value;
use std::{collections::BTreeSet, path::PathBuf, sync::Arc, time::Instant};
pub struct Neighbors {
    ds: Dataset,
    pub covered: usize,
    pub tail: usize,
    pub generation: String,
    pub build_ms: Option<f64>,
    pub plan: String,
    pub assignment_plan: String,
}
impl Neighbors {
    pub async fn open(generation: String, vectors: &[Vec<f64>]) -> Result<Self> {
        ensure!(!vectors.is_empty(), "no embeddings to index");
        let covered = if vectors.len() < 16 {
            vectors.len()
        } else {
            vectors.len() / 16 * 16
        };
        let root = PathBuf::from(
            std::env::var("TRAJECTORY_GROUP_INDEX_DIR")
                .context("configure local failure index directory")?,
        );
        std::fs::create_dir_all(&root)?;
        let path = root.join(&generation);
        let mut build_ms = None;
        if !path.exists() {
            let started = Instant::now();
            let tmp = tempfile::Builder::new()
                .prefix("building-")
                .tempdir_in(&root)?;
            let build = tmp.path().join("vectors.lance");
            let vector = FixedSizeListArray::from_iter_primitive::<Float32Type, _, _>(
                vectors
                    .iter()
                    .map(|v| Some(v.iter().map(|x| Some(*x as f32)))),
                384,
            );
            let schema = Arc::new(Schema::new(vec![
                Field::new("id", DataType::UInt32, false),
                Field::new("vector", vector.data_type().clone(), false),
            ]));
            let ids = UInt32Array::from_iter_values(0..u32::try_from(vectors.len())?);
            let batch = RecordBatch::try_new(
                schema.clone(),
                vec![Arc::new(ids) as ArrayRef, Arc::new(vector)],
            )?;
            let mut ds = Dataset::write(
                RecordBatchIterator::new(vec![Ok(batch.slice(0, covered))], schema.clone()),
                build.to_str().context("index path")?,
                None,
            )
            .await?;
            let params = VectorIndexParams::with_ivf_hnsw_sq_params(
                MetricType::L2,
                IvfBuildParams::new((covered / 256).clamp(1, 64)),
                HnswBuildParams::default(),
                SQBuildParams::default(),
            );
            ds.create_index(
                &["vector"],
                IndexType::Vector,
                Some("failure_hnsw".into()),
                &params,
                true,
            )
            .await?;
            if covered < batch.num_rows() {
                let tail = batch.slice(covered, batch.num_rows() - covered);
                ds.append(RecordBatchIterator::new(vec![Ok(tail)], schema), None)
                    .await?;
            }
            drop(ds);
            if let Err(e) = std::fs::rename(build, &path)
                && !path.exists()
            {
                return Err(e.into());
            }
            build_ms = Some(started.elapsed().as_secs_f64() * 1000.0);
        }
        let ds = Dataset::open(path.to_str().context("index path")?).await?;
        let stats: Value = serde_json::from_str(&ds.index_statistics("failure_hnsw").await?)?;
        let tail = vectors.len() - covered;
        ensure!(
            stats["num_indexed_rows"] == covered && stats["num_unindexed_rows"] == tail,
            "unexpected Lance failure-index coverage: {stats}"
        );
        Ok(Self {
            ds,
            covered,
            tail,
            generation,
            build_ms,
            plan: String::new(),
            assignment_plan: String::new(),
        })
    }
    pub async fn query(
        &mut self,
        vector: &[f64],
        k: usize,
        eligible: Option<&[usize]>,
        audit: bool,
    ) -> Result<BTreeSet<usize>> {
        let q = Float32Array::from_iter_values(vector.iter().map(|v| *v as f32));
        let mut scan = self.ds.scan();
        if let Some(ids) = eligible {
            if ids.is_empty() {
                return Ok(BTreeSet::new());
            }
            let values = ids
                .iter()
                .map(|&id| u32::try_from(id).map(lit))
                .collect::<Result<Vec<_>, _>>()?;
            scan.filter_expr(col("id").in_list(values, false))
                .prefilter(true);
        }
        scan.project(&["id"])?
            .nearest("vector", &q, k.min(self.covered + self.tail))?
            .nprobes(8)
            .refine(2);
        let plan = if eligible.is_some() {
            &mut self.assignment_plan
        } else {
            &mut self.plan
        };
        if plan.is_empty() {
            *plan = if audit {
                scan.analyze_plan().await?
            } else {
                scan.explain_plan(false).await?
            };
            ensure!(
                plan.contains("ANN") || plan.contains("IVF"),
                "vector index absent from query plan: {plan}"
            );
        }
        let batch = scan.try_into_batch().await?;
        let ids = batch
            .column_by_name("id")
            .context("missing neighbor identity")?
            .as_any()
            .downcast_ref::<UInt32Array>()
            .context("invalid neighbor identity")?;
        Ok(ids.values().iter().map(|v| *v as usize).collect())
    }
}
