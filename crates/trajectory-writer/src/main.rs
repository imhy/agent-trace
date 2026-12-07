use anyhow::Result;
use std::time::Duration;
use trajectory_catalog::Catalog;
use trajectory_journal::SegmentJournal;
use trajectory_model::{Storage, database_url};
#[tokio::main]
async fn main() -> Result<()> {
    let (once, compact) = match std::env::args().skip(1).collect::<Vec<_>>().as_slice() {
        [] => (false, false),
        [arg] if arg == "--once" => (true, false),
        [arg] if arg == "--compact" => (true, true),
        _ => anyhow::bail!("usage: trajectory-writer [--once|--compact]"),
    };
    let catalog = Catalog::connect(&database_url()).await?;
    let storage = Storage::from_env();
    let journal = SegmentJournal::new(catalog.clone(), &storage)?;
    let mut state = trajectory_writer::WriterState::default();
    if compact {
        state.request_compaction();
    }
    loop {
        let next_poll = tokio::time::Instant::now() + Duration::from_secs(1);
        if let Some(id) =
            trajectory_writer::project_once(&catalog, &journal, &storage, &mut state).await?
        {
            println!("Published R{id}");
        }
        if once {
            return Ok(());
        }
        tokio::time::sleep_until(next_poll).await;
    }
}
