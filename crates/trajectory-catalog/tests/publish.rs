use anyhow::Result;
use sqlx::PgPool;
use trajectory_catalog::{Catalog, TableVersion, Tables};
use trajectory_model::{TABLES, database_url};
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
    catalog.0.close().await;
    sqlx::query(&format!("DROP SCHEMA {schema} CASCADE"))
        .execute(&admin)
        .await?;
    Ok(())
}
