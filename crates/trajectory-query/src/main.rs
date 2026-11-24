use anyhow::Result;
use trajectory_catalog::Catalog;
use trajectory_model::{database_url, setting};

#[tokio::main]
async fn main() -> Result<()> {
    let catalog = Catalog::connect(&database_url()).await?;
    trajectory_query::serve(
        catalog,
        setting("TRAJECTORY_FLIGHT_ADDR", "127.0.0.1:50051").parse()?,
    )
    .await
}
