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
    pub event_identity_epoch: Option<i64>,
    pub refresh_event_index: bool,
}
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct TableVersion {
    pub uri: String,
    pub version: u64,
}
pub type Tables = BTreeMap<String, TableVersion>;
pub struct Release {
    pub id: i64,
    pub tables: Tables,
}

#[derive(Debug)]
pub struct IdentityEpochChanged;
impl std::fmt::Display for IdentityEpochChanged {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("event identity epoch changed during publication")
    }
}
impl std::error::Error for IdentityEpochChanged {}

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
        self.claim_with_identity_epoch(compact, false).await
    }

    pub async fn claim_with_identity_epoch(
        &self,
        compact: bool,
        track: bool,
    ) -> Result<Option<Claim>> {
        let mut tx = self.0.begin().await?;
        let (previous, generation): (i64, i64) =
            sqlx::query_as("SELECT current_id,generation FROM release_head FOR UPDATE")
                .fetch_one(&mut *tx)
                .await?;
        let old: Option<(Vec<i64>, bool, Option<i64>)> = sqlx::query_as(
            "SELECT input_cut, (tables ? $2 AND tables ? $3), event_identity_epoch FROM release WHERE id=$1",
        )
        .bind(previous)
        .bind(TOOL_ERRORS)
        .bind(LATENCY)
        .fetch_optional(&mut *tx)
        .await?;
        // A four-table predecessor gets one upgraded release even at the same cut.
        let (old_cut, complete, prior_epoch) = old.unwrap_or_else(|| (vec![1, 1], true, None));
        let epoch = if track {
            Some(
                sqlx::query_scalar::<_, i64>("SELECT value FROM identity_epoch WHERE singleton")
                    .fetch_one(&mut *tx)
                    .await?,
            )
        } else {
            None
        };
        let refresh = track && previous > 0 && epoch != prior_epoch;
        let cut = if compact {
            old_cut.clone()
        } else {
            sqlx::query_scalar("SELECT next_batch FROM source_head ORDER BY partition")
                .fetch_all(&mut *tx)
                .await?
        };
        if cut == old_cut && complete && !refresh && (!compact || previous == 0) {
            tx.commit().await?;
            return Ok(None);
        }
        let claim = Claim {
            id: Uuid::new_v4(),
            event_identity_epoch: epoch,
            refresh_event_index: refresh,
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
        sqlx::query("INSERT INTO work_intent(id, generation, predecessor, input_cut, state, event_identity_epoch) VALUES($1,$2,$3,$4,'staging',$5)")
            .bind(claim.id).bind(claim.generation).bind(previous).bind(&claim.cut[..]).bind(epoch).execute(&mut *tx).await?;
        tx.commit().await?;
        Ok(Some(claim))
    }

    pub async fn publish(&self, claim: &Claim, tables: &Tables) -> Result<i64> {
        ensure!(
            TABLES.iter().all(|name| tables.contains_key(*name))
                && tables.iter().all(|(name, t)| {
                    (TABLES.contains(&name.as_str())
                        || name == trajectory_model::TURN_SUMMARIES
                        || name == trajectory_model::TRACE_SUMMARIES
                        || name == trajectory_model::ACTIVITY
                        || name == trajectory_model::CONTRIBUTIONS
                        || name == trajectory_model::PAYLOAD_BINDINGS
                        || name == trajectory_model::REPLAY
                        || name == trajectory_model::experiment::TABLE
                        || (name == trajectory_model::experiment::CURRENT_FEEDBACK
                            || name == trajectory_model::experiment::MEMBERSHIP)
                            && tables.contains_key(trajectory_model::experiment::TABLE))
                        && t.version > 0
                        && !t.uri.is_empty()
                }),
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
        if let Some(expected) = claim.event_identity_epoch {
            let current: i64 =
                sqlx::query_scalar("SELECT value FROM identity_epoch WHERE singleton FOR SHARE")
                    .fetch_one(&mut *tx)
                    .await?;
            if current != expected {
                return Err(IdentityEpochChanged.into());
            }
        }
        let intent = sqlx::query(
            "UPDATE work_intent SET state='published' WHERE id=$1 AND state='staging'
            AND predecessor=$2 AND generation=$3 AND input_cut=$4 AND event_identity_epoch IS NOT DISTINCT FROM $5",
        )
        .bind(claim.id)
        .bind(claim.predecessor)
        .bind(claim.generation)
        .bind(&claim.cut[..])
        .bind(claim.event_identity_epoch)
        .execute(&mut *tx)
        .await?;
        ensure!(intent.rows_affected() == 1, "claim no longer owns this cut");
        sqlx::query("INSERT INTO release(id,intent,input_cut,tables,event_identity_epoch) VALUES($1,$2,$3,$4,$5)")
            .bind(id)
            .bind(claim.id)
            .bind(&claim.cut[..])
            .bind(sqlx::types::Json(tables))
            .bind(claim.event_identity_epoch)
            .execute(&mut *tx)
            .await?;
        tx.commit().await?;
        Ok(id)
    }

    pub async fn release(&self, id: Option<i64>) -> Result<Release> {
        let row = sqlx::query("SELECT id,tables FROM release WHERE id=COALESCE($1,(SELECT current_id FROM release_head))")
            .bind(id).fetch_optional(&self.0).await?.context("release does not exist")?;
        Ok(Release {
            id: row.try_get("id")?,
            tables: row.try_get::<sqlx::types::Json<Tables>, _>("tables")?.0,
        })
    }
}
