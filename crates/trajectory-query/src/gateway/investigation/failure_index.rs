//! Content-addressed Lance index of authorized, normalized failure embeddings.
use anyhow::{Context, Result, ensure};
use arrow_array::{
    Array, ArrayRef, FixedSizeListArray, Float32Array, RecordBatch, RecordBatchIterator,
    UInt32Array, types::Float32Type,
};
use datafusion::arrow::datatypes::{DataType, Field, Schema};
use lance::{
    Dataset,
    index::{DatasetIndexExt, vector::VectorIndexParams},
};
use lance_index::{
    IndexType,
    vector::{hnsw::builder::HnswBuildParams, ivf::IvfBuildParams, sq::builder::SQBuildParams},
};
use lance_linalg::distance::MetricType;
use sha2::{Digest, Sha256};
use std::{collections::BTreeSet, path::PathBuf, sync::Arc};
pub struct Neighbors {
    ds: Dataset,
    pub covered: usize,
    pub plan: String,
}
impl Neighbors {
    pub async fn open(
        scope: &str,
        policy: &str,
        version: &str,
        vectors: &[Vec<f64>],
    ) -> Result<Self> {
        ensure!(!vectors.is_empty(), "no embeddings to index");
        let covered = if vectors.len() < 16 {
            vectors.len()
        } else {
            vectors.len() / 16 * 16
        };
        let mut h = Sha256::new();
        h.update(serde_json::to_vec(&(
            "ivf-hnsw-sq-v1",
            scope,
            policy,
            version,
            covered,
        ))?);
        for v in &vectors[..covered] {
            for x in v {
                h.update((*x as f32).to_le_bytes());
            }
        }
        let root = PathBuf::from(
            std::env::var("TRAJECTORY_GROUP_INDEX_DIR")
                .context("configure local failure index directory")?,
        );
        std::fs::create_dir_all(&root)?;
        let path = root.join(hex::encode(h.finalize()));
        if !path.exists() {
            let tmp = tempfile::Builder::new()
                .prefix("building-")
                .tempdir_in(&root)?;
            let build = tmp.path().join("vectors.lance");
            let vector = FixedSizeListArray::from_iter_primitive::<Float32Type, _, _>(
                vectors[..covered]
                    .iter()
                    .map(|v| Some(v.iter().map(|x| Some(*x as f32)))),
                384,
            );
            let schema = Arc::new(Schema::new(vec![
                Field::new("id", DataType::UInt32, false),
                Field::new("vector", vector.data_type().clone(), false),
            ]));
            let ids = UInt32Array::from_iter_values(0..u32::try_from(covered)?);
            let batch = RecordBatch::try_new(
                schema.clone(),
                vec![Arc::new(ids) as ArrayRef, Arc::new(vector)],
            )?;
            let mut ds = Dataset::write(
                RecordBatchIterator::new(vec![Ok(batch)], schema),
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
            drop(ds);
            if let Err(e) = std::fs::rename(build, &path)
                && !path.exists()
            {
                return Err(e.into());
            }
        }
        let ds = Dataset::open(path.to_str().context("index path")?).await?;
        ensure!(
            ds.load_indices()
                .await?
                .iter()
                .any(|i| i.name == "failure_hnsw"),
            "missing vector index"
        );
        Ok(Self {
            ds,
            covered,
            plan: String::new(),
        })
    }
    pub async fn query(&mut self, vector: &[f64], k: usize) -> Result<BTreeSet<usize>> {
        let q = Float32Array::from_iter_values(vector.iter().map(|v| *v as f32));
        let mut scan = self.ds.scan();
        scan.project(&["id"])?
            .nearest("vector", &q, k.min(self.covered))?
            .nprobes(8)
            .refine(2);
        if self.plan.is_empty() {
            self.plan = scan
                .explain_plan(false)
                .await?
                .lines()
                .filter(|line| line.contains("ANN"))
                .map(str::trim)
                .collect::<Vec<_>>()
                .join("\n");
            ensure!(
                self.plan.contains("ANN") || self.plan.contains("IVF"),
                "vector index absent from query plan: {}",
                self.plan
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
