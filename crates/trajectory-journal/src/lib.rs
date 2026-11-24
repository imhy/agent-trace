//! Immutable S3 segments become readable when their receipt transaction commits.
use anyhow::{Result, ensure};
use async_trait::async_trait;
use bytes::Bytes;
use object_store::{ObjectStore, ObjectStoreExt, PutMode, aws::AmazonS3Builder, path::Path};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use sqlx::{PgConnection, Row};
use std::{ops::Range, sync::Arc};
use trajectory_catalog::Catalog;
use trajectory_model::Storage;
use uuid::Uuid;

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Receipt {
    pub incarnation: Uuid,
    pub partition: i16,
    pub batch_seq: i64,
    /// The first event position; subsequent events use their zero-based offset.
    pub ordinal: u32,
    pub event_count: i32,
}
pub struct Batch {
    pub protocol: String,
    pub token: String,
    pub partition: i16,
    pub count: i32,
    pub body: Bytes,
}
pub struct RegisteredBatch {
    /// Immutable evidence locator supplied by the journal implementation.
    pub evidence_ref: String,
    pub receipt: Receipt,
    pub protocol: String,
    pub token: String,
    pub body: Bytes,
}
#[derive(Debug, thiserror::Error)]
pub enum AdmissionError {
    #[error("batch token was already accepted with different content")]
    Conflict,
    #[error("journal writer has been fenced")]
    Fenced,
}

#[async_trait]
pub trait Journal: Send + Sync {
    async fn append(&self, batch: Batch, generation: i64) -> Result<Receipt>;
    async fn resolve(&self, protocol: &str, token: &str, digest: &str) -> Result<Option<Receipt>>;
    async fn read_range(&self, partition: i16, range: Range<i64>) -> Result<Vec<RegisteredBatch>>;
    async fn fence(&self, partition: i16) -> Result<i64>;
}

#[derive(Clone)]
pub struct SegmentJournal {
    catalog: Catalog,
    store: Arc<dyn ObjectStore>,
}
impl SegmentJournal {
    pub fn new(catalog: Catalog, storage: &Storage) -> Result<Self> {
        let store = AmazonS3Builder::new()
            .with_bucket_name(&storage.bucket)
            .with_region(&storage.region)
            .with_endpoint(&storage.endpoint)
            .with_allow_http(storage.endpoint.starts_with("http://"))
            .with_access_key_id(&storage.key)
            .with_secret_access_key(&storage.secret)
            .build()?;
        Ok(Self {
            catalog,
            store: Arc::new(store),
        })
    }
}

fn receipt(row: &sqlx::postgres::PgRow) -> Result<Receipt> {
    Ok(Receipt {
        incarnation: row.try_get("incarnation")?,
        partition: row.try_get("partition")?,
        batch_seq: row.try_get("batch_seq")?,
        ordinal: 0,
        event_count: row.try_get("event_count")?,
    })
}

async fn lookup(
    conn: &mut PgConnection,
    protocol: &str,
    token: &str,
    digest: &str,
) -> Result<Option<Receipt>> {
    let row = sqlx::query(
        "SELECT r.*, s.digest FROM receipt_batch r JOIN segment s USING(object_key)
        WHERE r.protocol=$1 AND r.token=$2",
    )
    .bind(protocol)
    .bind(token)
    .fetch_optional(conn)
    .await?;
    let Some(row) = row else { return Ok(None) };
    if row.try_get::<String, _>("digest")? != digest {
        return Err(AdmissionError::Conflict.into());
    }
    Ok(Some(receipt(&row)?))
}

#[async_trait]
impl Journal for SegmentJournal {
    async fn resolve(&self, protocol: &str, token: &str, digest: &str) -> Result<Option<Receipt>> {
        lookup(
            &mut *self.catalog.0.acquire().await?,
            protocol,
            token,
            digest,
        )
        .await
    }
    async fn append(&self, batch: Batch, generation: i64) -> Result<Receipt> {
        ensure!(
            (0..2).contains(&batch.partition) && batch.count > 0,
            "invalid partition or empty batch"
        );
        let digest = hex::encode(Sha256::digest(&batch.body));
        if let Some(accepted) = self.resolve(&batch.protocol, &batch.token, &digest).await? {
            return Ok(accepted);
        }
        let key = format!("segments/{digest}");
        let path = Path::from(key.as_str());
        let size = batch.body.len() as i64;
        match self
            .store
            .put_opts(&path, batch.body.into(), PutMode::Create.into())
            .await
        {
            Ok(_) | Err(object_store::Error::AlreadyExists { .. }) => (),
            Err(e) => return Err(e.into()),
        }
        trajectory_model::crash_checkpoint("after-object-write");
        let mut tx = self.catalog.0.begin().await?;
        // Serialize the token even when two submissions select different partitions.
        sqlx::query("SELECT pg_advisory_xact_lock(hashtextextended($1,1))")
            .bind(&batch.token)
            .execute(&mut *tx)
            .await?;
        if let Some(accepted) = lookup(&mut tx, &batch.protocol, &batch.token, &digest).await? {
            tx.commit().await?;
            return Ok(accepted);
        }
        let (incarnation, seq): (Uuid, i64) = sqlx::query_as(
            "UPDATE source_head SET next_batch=next_batch+1
            WHERE partition=$1 AND generation=$2 RETURNING incarnation,next_batch-1",
        )
        .bind(batch.partition)
        .bind(generation)
        .fetch_optional(&mut *tx)
        .await?
        .ok_or(AdmissionError::Fenced)?;
        sqlx::query("INSERT INTO segment(object_key,digest,size_bytes) VALUES($1,$2,$3) ON CONFLICT DO NOTHING")
            .bind(&key).bind(&digest).bind(size).execute(&mut *tx).await?;
        sqlx::query("INSERT INTO receipt_batch(protocol,token,partition,incarnation,batch_seq,event_count,object_key)
            VALUES($1,$2,$3,$4,$5,$6,$7)")
            .bind(batch.protocol).bind(batch.token).bind(batch.partition).bind(incarnation)
            .bind(seq).bind(batch.count).bind(key).execute(&mut *tx).await?;
        tx.commit().await?;
        trajectory_model::crash_checkpoint("after-catalog-commit");
        Ok(Receipt {
            incarnation,
            partition: batch.partition,
            batch_seq: seq,
            ordinal: 0,
            event_count: batch.count,
        })
    }
    async fn read_range(&self, partition: i16, range: Range<i64>) -> Result<Vec<RegisteredBatch>> {
        ensure!(
            range.start >= 1 && range.end >= range.start,
            "invalid batch range"
        );
        let rows = sqlx::query(
            "SELECT r.*,s.digest FROM receipt_batch r JOIN segment s USING(object_key)
            WHERE partition=$1 AND batch_seq >= $2 AND batch_seq < $3 ORDER BY batch_seq",
        )
        .bind(partition)
        .bind(range.start)
        .bind(range.end)
        .fetch_all(&self.catalog.0)
        .await?;
        ensure!(
            rows.len() as i64 == range.end - range.start,
            "journal range has missing batches"
        );
        let mut batches = Vec::with_capacity(rows.len());
        for row in rows {
            let path = Path::from(row.try_get::<String, _>("object_key")?);
            let body = self.store.get(&path).await?.bytes().await?;
            ensure!(
                hex::encode(Sha256::digest(&body)) == row.try_get::<String, _>("digest")?,
                "segment digest mismatch"
            );
            batches.push(RegisteredBatch {
                evidence_ref: path.to_string(),
                receipt: receipt(&row)?,
                token: row.try_get("token")?,
                protocol: row.try_get("protocol")?,
                body,
            });
        }
        Ok(batches)
    }
    async fn fence(&self, partition: i16) -> Result<i64> {
        Ok(sqlx::query_scalar("UPDATE source_head SET generation=generation+1 WHERE partition=$1 RETURNING generation")
            .bind(partition).fetch_one(&self.catalog.0).await?)
    }
}
