//! The PostgreSQL catalog owns release visibility and both input frontiers.
use anyhow::{Context, Result, ensure};
use serde::{Deserialize, Serialize};
use sqlx::{PgPool, Row, postgres::PgPoolOptions};
use std::collections::BTreeMap;
use trajectory_model::{LATENCY, Scope, TABLES, TOOL_ERRORS};
use uuid::Uuid;

#[derive(Clone)]
pub struct Catalog(pub PgPool, pub Scope);
#[derive(Debug, Clone)]
pub struct Claim {
    pub id: Uuid,
    pub predecessor: i64,
    pub generation: i64,
    /// Next batch exclusive for partitions zero and one.
    pub cut: [i64; 2],
    pub previous_cut: [i64; 2],
}
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct TableVersion {
    pub uri: String,
    pub version: u64,
}
pub type Tables = BTreeMap<String, TableVersion>;
pub const INDEX_PAGE_BATCH: usize = 32;

#[derive(Debug)]
pub struct IndexPage {
    pub release_id: i64,
    pub kind: i16,
    pub lo: Vec<u8>,
    pub hi: Vec<u8>,
    pub object_key: String,
    pub byte_offset: i64,
    pub byte_length: i64,
    pub trace_filter: Option<Vec<u8>>,
}

pub struct Release {
    pub index_base: Option<i64>,
    pub id: i64,
    pub tables: Tables,
}

impl Catalog {
    pub async fn connect(url: &str) -> Result<Self> {
        Self::connect_scoped(url, Scope::local()?).await
    }
    pub async fn connect_scoped(url: &str, scope: Scope) -> Result<Self> {
        let pool = PgPoolOptions::new().max_connections(8).connect(url).await?;
        let mut tx = pool.begin().await?;
        sqlx::query("SELECT pg_advisory_xact_lock(8372194)")
            .execute(&mut *tx)
            .await?;
        sqlx::raw_sql(include_str!("../sql/catalog.sql"))
            .execute(&mut *tx)
            .await?;
        // Pre-scope receipts and releases belong to the historical default project.
        sqlx::query("INSERT INTO catalog_scope(singleton,name) SELECT true,'default/trajectory' WHERE EXISTS (SELECT 1 FROM receipt_batch) OR EXISTS (SELECT 1 FROM release) ON CONFLICT DO NOTHING").execute(&mut *tx).await?;
        sqlx::query(
            "INSERT INTO catalog_scope(singleton,name) VALUES(true,$1) ON CONFLICT DO NOTHING",
        )
        .bind(scope.name())
        .execute(&mut *tx)
        .await?;
        let owner: String = sqlx::query_scalar("SELECT name FROM catalog_scope")
            .fetch_one(&mut *tx)
            .await?;
        ensure!(
            owner == scope.name(),
            "catalog belongs to a different tenant/project"
        );
        tx.commit().await?;
        Ok(Self(pool, scope))
    }

    pub async fn signing_key(&self) -> Result<String> {
        Ok(
            sqlx::query_scalar::<_, Uuid>("SELECT signing_key FROM release_head")
                .fetch_one(&self.0)
                .await?
                .to_string(),
        )
    }

    pub async fn claim(&self) -> Result<Option<Claim>> {
        self.claim_for_publish(false).await
    }

    /// Ordinary writes stage detached versions. Only maintenance moves a
    /// table's Lance mainline. Serialize restore and rewrite for this scope.
    pub async fn lock_compaction(&self) -> Result<sqlx::Transaction<'_, sqlx::Postgres>> {
        let mut tx = self.0.begin().await?;
        sqlx::query("SELECT pg_advisory_xact_lock(hashtextextended($1, 0))")
            .bind(format!("trajectory/compaction/{}", self.1.name()))
            .execute(&mut *tx)
            .await?;
        Ok(tx)
    }

    pub async fn claim_for_publish(&self, compact: bool) -> Result<Option<Claim>> {
        let mut tx = self.0.begin().await?;
        let (previous, generation): (i64, i64) =
            sqlx::query_as("SELECT current_id,generation FROM release_head FOR UPDATE")
                .fetch_one(&mut *tx)
                .await?;
        let old: Option<(Vec<i64>, bool)> = sqlx::query_as(
            "SELECT input_cut, (tables ? $2 AND tables ? $3) FROM release WHERE id=$1",
        )
        .bind(previous)
        .bind(TOOL_ERRORS)
        .bind(LATENCY)
        .fetch_optional(&mut *tx)
        .await?;
        // A four-table predecessor gets one upgraded release even at the same cut.
        let (old_cut, complete) = old.unwrap_or_else(|| (vec![1, 1], true));
        let cut = if compact {
            old_cut.clone()
        } else {
            sqlx::query_scalar("SELECT next_batch FROM source_head ORDER BY partition")
                .fetch_all(&mut *tx)
                .await?
        };
        if cut == old_cut && complete && (!compact || previous == 0) {
            tx.commit().await?;
            return Ok(None);
        }
        let claim = Claim {
            id: Uuid::new_v4(),
            predecessor: previous,
            generation: generation + 1,
            previous_cut: old_cut
                .try_into()
                .map_err(|_| anyhow::anyhow!("invalid predecessor cut"))?,
            cut: cut
                .try_into()
                .map_err(|_| anyhow::anyhow!("catalog must contain two partitions"))?,
        };
        sqlx::query("UPDATE work_intent SET state='superseded' WHERE state='staging'")
            .execute(&mut *tx)
            .await?;
        sqlx::query("UPDATE release_head SET generation=$1")
            .bind(claim.generation)
            .execute(&mut *tx)
            .await?;
        sqlx::query("INSERT INTO work_intent(id, generation, predecessor, input_cut, state) VALUES($1,$2,$3,$4,'staging')")
            .bind(claim.id).bind(claim.generation).bind(previous).bind(&claim.cut[..]).execute(&mut *tx).await?;
        tx.commit().await?;
        Ok(Some(claim))
    }

    pub async fn publish(&self, claim: &Claim, tables: &Tables) -> Result<i64> {
        self.publish_with_index(claim, tables, None, &[]).await
    }

    pub async fn publish_with_index(
        &self,
        claim: &Claim,
        tables: &Tables,
        base: Option<i64>,
        pages: &[IndexPage],
    ) -> Result<i64> {
        ensure!(
            tables.len() == TABLES.len()
                && TABLES.iter().all(|name| tables
                    .get(*name)
                    .is_some_and(|t| t.version > 0 && !t.uri.is_empty())),
            "incomplete release manifest"
        );
        let mut tx = self.0.begin().await?;
        let id = claim.predecessor + 1;
        let moved = sqlx::query(
            "UPDATE release_head SET current_id=$1 WHERE generation=$2 AND current_id=$3",
        )
        .bind(id)
        .bind(claim.generation)
        .bind(claim.predecessor)
        .execute(&mut *tx)
        .await?;
        ensure!(
            moved.rows_affected() == 1,
            "stale generation or predecessor"
        );
        let intent = sqlx::query(
            "UPDATE work_intent SET state='published' WHERE id=$1 AND state='staging'
            AND predecessor=$2 AND generation=$3 AND input_cut=$4",
        )
        .bind(claim.id)
        .bind(claim.predecessor)
        .bind(claim.generation)
        .bind(&claim.cut[..])
        .execute(&mut *tx)
        .await?;
        ensure!(intent.rows_affected() == 1, "claim no longer owns this cut");
        sqlx::query(
            "INSERT INTO release(id,intent,input_cut,tables,index_base) VALUES($1,$2,$3,$4,$5)",
        )
        .bind(id)
        .bind(claim.id)
        .bind(&claim.cut[..])
        .bind(sqlx::types::Json(tables))
        .bind(base)
        .execute(&mut *tx)
        .await?;
        for chunk in pages.chunks(500) {
            let mut insert = sqlx::QueryBuilder::new(
                "INSERT INTO release_index_page(release_id,kind,lo,hi,object_key,byte_offset,byte_length,trace_filter) ",
            );
            insert.push_values(chunk, |mut b, p| {
                b.push_bind(id)
                    .push_bind(p.kind)
                    .push_bind(&p.lo)
                    .push_bind(&p.hi)
                    .push_bind(&p.object_key)
                    .push_bind(p.byte_offset)
                    .push_bind(p.byte_length)
                    .push_bind(&p.trace_filter);
            });
            insert.build().execute(&mut *tx).await?;
        }
        tx.commit().await?;
        Ok(id)
    }

    pub async fn index_pages(
        &self,
        release: &Release,
        kind: i16,
        low: &[u8],
        high: &[u8],
        after: Option<&IndexPage>,
        trace_bits: Option<[i32; 4]>,
    ) -> Result<Vec<IndexPage>> {
        let (key, version, offset) = after
            .map(|p| (p.lo.as_slice(), p.release_id, p.byte_offset))
            .unwrap_or((&[], -1, -1));
        let rows = sqlx::query("SELECT release_id,kind,lo,hi,object_key,byte_offset,byte_length FROM release_index_page
            WHERE kind=$1 AND release_id BETWEEN $2 AND $3 AND hi >= $4 AND lo < $5
            AND (lo,release_id,byte_offset)>($6,$7,$8)
            AND ($10::integer IS NULL OR trace_filter IS NULL OR
                (get_bit(trace_filter,$10)=1 AND get_bit(trace_filter,$11)=1
                 AND get_bit(trace_filter,$12)=1 AND get_bit(trace_filter,$13)=1))
            ORDER BY lo,release_id,byte_offset LIMIT $9")
            .bind(kind).bind(release.index_base.context("release has no page directory")?).bind(release.id)
            .bind(low).bind(high).bind(key).bind(version).bind(offset).bind(INDEX_PAGE_BATCH as i64)
            .bind(trace_bits.map(|b|b[0])).bind(trace_bits.map(|b|b[1])).bind(trace_bits.map(|b|b[2])).bind(trace_bits.map(|b|b[3])).fetch_all(&self.0).await?;
        rows.into_iter()
            .map(|r| {
                Ok(IndexPage {
                    release_id: r.try_get(0)?,
                    kind: r.try_get(1)?,
                    lo: r.try_get(2)?,
                    hi: r.try_get(3)?,
                    object_key: r.try_get(4)?,
                    byte_offset: r.try_get(5)?,
                    byte_length: r.try_get(6)?,
                    trace_filter: None,
                })
            })
            .collect()
    }

    pub async fn release(&self, id: Option<i64>) -> Result<Release> {
        let row = sqlx::query("SELECT id,tables,index_base FROM release WHERE id=COALESCE($1,(SELECT current_id FROM release_head))")
            .bind(id).fetch_optional(&self.0).await?.context("release does not exist")?;
        Ok(Release {
            index_base: row.try_get("index_base")?,
            id: row.try_get("id")?,
            tables: row.try_get::<sqlx::types::Json<Tables>, _>("tables")?.0,
        })
    }
}
