//! Immutable S3 segments become readable when their receipt transaction commits.
pub mod frame;
mod identity;
pub mod payload;
mod quorum;
use anyhow::Context;
use anyhow::{Result, ensure};
use async_trait::async_trait;
use bytes::Bytes;
use object_store::{ObjectStore, ObjectStoreExt, PutMode, path::Path};
use quorum::Quorum;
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
    wal: Option<Quorum>,
    identity: Option<Arc<tokio::sync::Mutex<identity::Directory>>>,
}
impl SegmentJournal {
    pub fn new(catalog: Catalog, storage: &Storage) -> Result<Self> {
        Ok(Self {
            catalog,
            store: storage.object_store()?,
            wal: Quorum::configured()?,
            identity: identity::Directory::from_env()?
                .map(|d| Arc::new(tokio::sync::Mutex::new(d))),
        })
    }
    async fn find(
        &self,
        conn: &mut PgConnection,
        protocol: &str,
        token: &str,
        digest: &str,
    ) -> Result<Option<Receipt>> {
        if let Some(directory) = &self.identity
            && directory
                .lock()
                .await
                .negative(conn, protocol, token)
                .await?
        {
            return Ok(None);
        }
        let result = lookup(conn, protocol, token, digest).await?;
        if std::env::var_os("TRAJECTORY_IDENTITY_TRACE").is_some() {
            eprintln!("identity_exact hit={}", result.is_some());
        }
        Ok(result)
    }
    async fn stored_body(&self, key: &str, digest: &str) -> Result<Bytes> {
        let bytes = self.store.get(&Path::from(key)).await?.bytes().await?;
        ensure!(
            frame::digest(&bytes) == digest,
            "archived evidence digest mismatch"
        );
        Ok(bytes)
    }
    pub async fn archive_before(&self, partition: i16, floor: i64, collect: bool) -> Result<usize> {
        ensure!(
            (0..2).contains(&partition) && floor >= 1,
            "invalid retention floor"
        );
        let wal = self.wal.as_ref().context("requires nvme journal")?;
        let rows=sqlx::query("SELECT w.*,r.object_key,s.digest FROM wal_decision w JOIN receipt_batch r USING(partition,incarnation,batch_seq) JOIN segment s USING(object_key) WHERE partition=$1 AND batch_seq<$2 AND NOT collected AND (NOT archived OR $3) ORDER BY batch_seq")
        .bind(partition).bind(floor).bind(collect).fetch_all(&self.catalog.0).await?;
        for row in &rows {
            let frame: String = row.try_get("frame_key")?;
            let key: String = row.try_get("object_key")?;
            let digest: String = row.try_get("digest")?;
            if !row.try_get::<bool, _>("archived")? {
                let (_, bytes) = wal.read(&frame).await?;
                ensure!(
                    frame::digest(&bytes) == digest,
                    "archive digest differs from receipt"
                );
                match self
                    .store
                    .put_opts(
                        &Path::from(key.as_str()),
                        bytes.into(),
                        PutMode::Create.into(),
                    )
                    .await
                {
                    Ok(_) | Err(object_store::Error::AlreadyExists { .. }) => (),
                    Err(e) => return Err(e.into()),
                }
            }
            self.stored_body(&key, &digest).await?;
            sqlx::query("UPDATE wal_decision SET archived=true WHERE frame_key=$1")
                .bind(&frame)
                .execute(&self.catalog.0)
                .await?;
            if collect {
                wal.collect(&frame).await?;
                sqlx::query("UPDATE wal_decision SET collected=true WHERE frame_key=$1")
                    .bind(&frame)
                    .execute(&self.catalog.0)
                    .await?;
            }
        }
        Ok(rows.len())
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
        self.find(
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
        let key = self.catalog.1.object(&format!("segments/{digest}"));
        let path = Path::from(key.as_str());
        let size = batch.body.len() as i64;
        if self.wal.is_none() {
            match self
                .store
                .put_opts(&path, batch.body.clone().into(), PutMode::Create.into())
                .await
            {
                Ok(_) | Err(object_store::Error::AlreadyExists { .. }) => (),
                Err(e) => return Err(e.into()),
            }
            trajectory_model::crash_checkpoint("after-object-write");
        }
        let mut tx = self.catalog.0.begin().await?;
        // Serialize the token even when two submissions select different partitions.
        sqlx::query("SELECT pg_advisory_xact_lock(hashtextextended($1,1))")
            .bind(&batch.token)
            .execute(&mut *tx)
            .await?;
        if let Some(accepted) = self
            .find(&mut tx, &batch.protocol, &batch.token, &digest)
            .await?
        {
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
        let physical = if let Some(wal) = &self.wal {
            let d = frame::Decision {
                scope: self.catalog.1.name(),
                incarnation,
                partition: batch.partition,
                epoch: generation,
                seq,
                protocol: batch.protocol.clone(),
                token: batch.token.clone(),
                count: batch.count,
                digest: digest.clone(),
            };
            let res = wal.write(&d, &batch.body).await?;
            trajectory_model::crash_checkpoint("after-object-write");
            Some(res)
        } else {
            None
        };
        sqlx::query("INSERT INTO segment(object_key,digest,size_bytes) VALUES($1,$2,$3) ON CONFLICT DO NOTHING")
            .bind(&key).bind(&digest).bind(size).execute(&mut *tx).await?;
        sqlx::query("INSERT INTO receipt_batch(protocol,token,partition,incarnation,batch_seq,event_count,object_key)
            VALUES($1,$2,$3,$4,$5,$6,$7)")
            .bind(batch.protocol).bind(batch.token).bind(batch.partition).bind(incarnation)
            .bind(seq).bind(batch.count).bind(key).execute(&mut *tx).await?;
        if let Some((frame, replicas)) = physical {
            sqlx::query("INSERT INTO wal_decision(partition,incarnation,batch_seq,epoch,frame_key,replicas) VALUES($1,$2,$3,$4,$5,$6)")
              .bind(batch.partition).bind(incarnation).bind(seq).bind(generation).bind(frame).bind(replicas).execute(&mut *tx).await?;
        }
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
            "SELECT r.*,s.digest,w.frame_key,w.archived,w.epoch FROM receipt_batch r JOIN segment s USING(object_key) LEFT JOIN wal_decision w USING(partition,incarnation,batch_seq)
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
            let body = match (
                row.try_get::<Option<String>, _>("frame_key")?,
                row.try_get::<Option<bool>, _>("archived")?,
            ) {
                (Some(key), Some(false)) => {
                    let wal = self
                        .wal
                        .as_ref()
                        .context("unarchived receipt requires WAL replica configuration")?;
                    match wal.read(&key).await {
                        Ok((d, bytes)) => {
                            ensure!(
                                d.scope == self.catalog.1.name()
                                    && d.incarnation == row.try_get::<Uuid, _>("incarnation")?
                                    && d.partition == partition
                                    && d.seq == row.try_get::<i64, _>("batch_seq")?
                                    && d.epoch == row.try_get::<i64, _>("epoch")?
                                    && d.protocol == row.try_get::<String, _>("protocol")?
                                    && d.token == row.try_get::<String, _>("token")?
                                    && d.count == row.try_get::<i32, _>("event_count")?,
                                "frame does not match registered decision"
                            );
                            bytes
                        }
                        Err(e) => {
                            let archived: bool = sqlx::query_scalar(
                                "SELECT archived FROM wal_decision WHERE frame_key=$1",
                            )
                            .bind(key)
                            .fetch_one(&self.catalog.0)
                            .await?;
                            if !archived {
                                return Err(e);
                            }
                            self.store.get(&path).await?.bytes().await?
                        }
                    }
                }
                _ => self.store.get(&path).await?.bytes().await?,
            };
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
        let mut tx = self.catalog.0.begin().await?;
        let (inc,epoch):(Uuid,i64)=sqlx::query_as("UPDATE source_head SET generation=generation+1 WHERE partition=$1 RETURNING incarnation,generation").bind(partition).fetch_one(&mut *tx).await?;
        if let Some(wal) = &self.wal {
            wal.fence(inc, partition, epoch).await?;
        }
        tx.commit().await?;
        Ok(epoch)
    }
}
