//! Project-local, immutable versions of saved investigation definitions.
use super::*;

pub(super) async fn save(
    g: &Gateway,
    kind: &str,
    name: &str,
    version: i64,
    release: i64,
    spec: Value,
) -> Result<()> {
    ensure!(
        !name.trim().is_empty() && version > 0 && release > 0,
        "expected name, positive version and sealed release"
    );
    let mut tx = g.catalog.0.begin().await?;
    let lock = serde_json::to_string(&(g.catalog.1.name(), kind, name))?;
    sqlx::query("SELECT pg_advisory_xact_lock(hashtextextended($1, 0))")
        .bind(lock)
        .execute(&mut *tx)
        .await?;
    let existing:Option<(i64,Value)>=sqlx::query_as("SELECT release_id,specification FROM investigation_definition WHERE kind=$1 AND name=$2 AND version=$3")
        .bind(kind).bind(name).bind(version).fetch_optional(&mut *tx).await?;
    if let Some((cut, old)) = existing {
        ensure!(cut == release && old == spec, "definition version conflict");
    } else {
        let previous:i64=sqlx::query_scalar("SELECT COALESCE(MAX(version),0) FROM investigation_definition WHERE kind=$1 AND name=$2")
            .bind(kind).bind(name).fetch_one(&mut *tx).await?;
        ensure!(
            Some(version) == previous.checked_add(1),
            "expected the next definition version"
        );
        if kind == "rule" && previous > 0 {
            let start: i64 = sqlx::query_scalar("SELECT release_id FROM investigation_definition WHERE kind=$1 AND name=$2 AND version=$3")
                .bind(kind).bind(name).bind(previous).fetch_one(&mut *tx).await?;
            ensure!(
                release >= start,
                "rule activation precedes previous version"
            );
        }
        sqlx::query("INSERT INTO investigation_definition(kind,name,version,release_id,specification) VALUES ($1,$2,$3,$4,$5)")
            .bind(kind).bind(name).bind(version).bind(release).bind(spec).execute(&mut *tx).await?;
    }
    tx.commit().await?;
    Ok(())
}

pub(super) async fn load(
    g: &Gateway,
    kind: &str,
    name: &str,
    version: Option<i64>,
) -> Result<(i64, i64, Value)> {
    sqlx::query_as("SELECT version,release_id,specification FROM investigation_definition WHERE kind=$1 AND name=$2
        AND ($3::bigint IS NULL OR version=$3) ORDER BY version DESC LIMIT 1").bind(kind).bind(name).bind(version)
        .fetch_optional(&g.catalog.0).await?.context("unknown definition")
}
