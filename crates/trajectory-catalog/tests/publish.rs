use anyhow::Result;
use sqlx::PgPool;
use trajectory_catalog::{Catalog, TableVersion, Tables};
use trajectory_model::{TABLES, TOOL_ERRORS, database_url};
use uuid::Uuid;

#[tokio::test]
#[ignore = "requires PostgreSQL; run with make test-stage-b"]
async fn only_current_writer_can_advance_the_release() -> Result<()> {
    let url = database_url();
    let admin = PgPool::connect(&url).await?;
    let schema = format!("test_{}", Uuid::new_v4().simple());
    sqlx::query(&format!("CREATE SCHEMA {schema}"))
        .execute(&admin)
        .await?;
    let separator = if url.contains('?') { '&' } else { '?' };
    let catalog =
        Catalog::connect(&format!("{url}{separator}options=-csearch_path%3D{schema}")).await?;
    let tables: Tables = TABLES
        .map(|name| {
            (
                name.to_owned(),
                TableVersion {
                    uri: name.into(),
                    version: 1,
                },
            )
        })
        .into();
    assert!(catalog.claim().await?.is_none());
    sqlx::query("UPDATE source_head SET next_batch=2 WHERE partition=0")
        .execute(&catalog.0)
        .await?;
    let stale = catalog.claim().await?.unwrap();
    let first = catalog.claim().await?.unwrap();
    assert!(catalog.publish(&stale, &tables).await.is_err());
    let mut legacy_manifest = tables.clone();
    legacy_manifest.remove(TOOL_ERRORS);
    assert!(catalog.publish(&first, &legacy_manifest).await.is_err());
    assert!(catalog.release(None).await.is_err());
    assert_eq!(catalog.publish(&first, &tables).await?, 1);
    sqlx::query("UPDATE source_head SET next_batch=2 WHERE partition=1")
        .execute(&catalog.0)
        .await?;
    let second = catalog.claim().await?.unwrap();
    let mut wrong = second.clone();
    wrong.predecessor = 0;
    assert!(catalog.publish(&wrong, &tables).await.is_err());
    assert_eq!(catalog.release(None).await?.id, 1);
    assert_eq!(catalog.publish(&second, &tables).await?, 2);
    assert!(catalog.claim().await?.is_none());
    assert_eq!(catalog.release(Some(1)).await?.id, 1);
    // Simulate a catalog left by the four-table writer at this same input cut.
    sqlx::query("UPDATE release SET tables = $1 WHERE id = 2")
        .bind(sqlx::types::Json(&legacy_manifest))
        .execute(&catalog.0)
        .await?;
    let upgrade = catalog.claim().await?.unwrap();
    assert_eq!(upgrade.cut, second.cut);
    assert_eq!(catalog.publish(&upgrade, &tables).await?, 3);
    assert!(catalog.claim().await?.is_none());
    assert!(
        !catalog
            .release(Some(2))
            .await?
            .tables
            .contains_key(TOOL_ERRORS)
    );
    sqlx::query("UPDATE source_head SET next_batch=3 WHERE partition=0")
        .execute(&catalog.0)
        .await?;
    let stale = catalog.claim().await?.unwrap();
    let owner = catalog.claim().await?.unwrap();
    assert!(catalog.publish(&stale, &tables).await.is_err());
    // A manifest insert that fails after updating the head and intent must
    // roll back both. The current owner can retry the same claim.
    sqlx::query("ALTER TABLE release ADD CONSTRAINT fail_manifest CHECK(id <> 4)")
        .execute(&catalog.0)
        .await?;
    assert!(catalog.publish(&owner, &tables).await.is_err());
    assert_eq!(catalog.release(None).await?.id, 3);
    sqlx::query("ALTER TABLE release DROP CONSTRAINT fail_manifest")
        .execute(&catalog.0)
        .await?;
    assert_eq!(catalog.publish(&owner, &tables).await?, 4);
    assert_eq!(catalog.release(Some(4)).await?.tables["runs"].version, 1);
    // An erasure during staging invalidates the old work even when its
    // receipt cut and writer generation still match.
    let stale_filter = catalog
        .claim_with_identity_epoch(false, true)
        .await?
        .unwrap();
    assert!(stale_filter.refresh_event_index);
    sqlx::query("UPDATE identity_epoch SET value=value+1")
        .execute(&catalog.0)
        .await?;
    let error = catalog.publish(&stale_filter, &tables).await.unwrap_err();
    assert!(error.is::<trajectory_catalog::IdentityEpochChanged>());
    assert_eq!(catalog.release(None).await?.id, 4);
    let fresh = catalog
        .claim_with_identity_epoch(false, true)
        .await?
        .unwrap();
    assert!(fresh.refresh_event_index);
    assert_eq!(fresh.cut, stale_filter.cut);
    assert_eq!(catalog.publish(&fresh, &tables).await?, 5);
    assert!(
        catalog
            .claim_with_identity_epoch(false, true)
            .await?
            .is_none()
    );
    catalog.0.close().await;
    sqlx::query(&format!("DROP SCHEMA {schema} CASCADE"))
        .execute(&admin)
        .await?;
    Ok(())
}
