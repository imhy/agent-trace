//! Materialize a complete, immutable snapshot for a claimed batch cut.
mod activity;
mod compaction;
pub mod contributions;
mod experiment_winners;
mod experiments;
mod indexes;
pub mod latency;
pub mod monitor;
mod payload_bindings;
pub mod projection;
mod repair;
mod replay;
pub use replay::nodes as replay_nodes;
mod schema_upgrade;
mod trace_summaries;
mod turn_summaries;
mod windows;
use anyhow::{Context, Result};
use arrow_array::{RecordBatch, RecordBatchIterator};
use arrow_schema::{DataType, Field, Schema, TimeUnit};
use datafusion::prelude::{Expr, col, lit};
use lance::dataset::builder::DatasetBuilder;
use lance::{
    Dataset,
    dataset::{CommitBuilder, DeleteBuilder, InsertBuilder, WriteMode, WriteParams},
};
use lance_io::object_store::{ObjectStoreParams, StorageOptionsAccessor};
use serde_json::Value;
use std::{
    collections::{BTreeMap, HashSet},
    sync::Arc,
};
use trajectory_catalog::{Catalog, TableVersion, Tables};
use trajectory_journal::Journal;
use trajectory_model::{LATENCY, Storage, TABLES, TOOL_ERRORS};

pub fn schema(name: &str) -> Arc<Schema> {
    use DataType::{Int64, Utf8};
    let time = DataType::Timestamp(TimeUnit::Nanosecond, Some("UTC".into()));
    if name == trajectory_model::TURN_SUMMARIES {
        return turn_summaries::schema();
    }
    if name == trajectory_model::TRACE_SUMMARIES {
        return trace_summaries::schema();
    }
    if name == trajectory_model::ACTIVITY {
        return activity::schema();
    }
    if name == trajectory_model::PAYLOAD_BINDINGS {
        return payload_bindings::binding_schema();
    }
    if name == monitor::EXPORTS {
        return monitor::export_schema();
    }
    if name == monitor::TABLE {
        return monitor::schema();
    }
    if name == trajectory_model::CONTRIBUTIONS {
        return contributions::schema();
    }
    if name == trajectory_model::REPLAY {
        return replay::schema();
    }
    if matches!(
        name,
        trajectory_model::experiment::TABLE
            | trajectory_model::experiment::CURRENT_FEEDBACK
            | trajectory_model::experiment::MEMBERSHIP
    ) {
        return experiments::schema(name);
    }
    if name == LATENCY {
        return latency::schema();
    }
    if name == TOOL_ERRORS {
        return Arc::new(Schema::new(vec![
            Field::new("project_id", Utf8, false),
            Field::new("window_start", time, false),
            Field::new("error_count", Int64, false),
        ]));
    }
    let mut fields = vec![
        Field::new("project_id", Utf8, false),
        Field::new("source_ns", Utf8, false),
        Field::new("trace_id", Utf8, false),
    ];
    let cols = match name {
        "raw_receipts" => vec![
            ("event_id", Utf8, false),
            ("protocol", Utf8, false),
            ("batch_token", Utf8, false),
            ("evidence_ref", Utf8, false),
        ],
        "events" => vec![
            ("identity_key", Utf8, false),
            ("event_id", Utf8, false),
            ("run_id", Utf8, false),
            ("attempt_id", Utf8, true),
            ("parent_run_id", Utf8, true),
            ("retry_of", Utf8, true),
            ("kind", Utf8, false),
            ("status", Utf8, true),
            ("revision", Int64, false),
            ("event_time", time, false),
        ],
        "runs" => vec![
            ("run_id", Utf8, false),
            ("tenant_id", Utf8, false),
            ("start_order_key", Utf8, false),
            ("status_order_key", Utf8, false),
            ("oldest_order_key", Utf8, false),
            ("root_newest_key", Utf8, true),
            ("root_oldest_key", Utf8, true),
            (trajectory_model::STREAM_WINDOW, Int64, true),
            ("parent_run_id", Utf8, true),
            ("status", Utf8, false),
            ("start_time", time.clone(), true),
            ("end_time", time, true),
            ("failed_attempts", Int64, false),
            ("revision", Int64, false),
            ("fact_digest", Utf8, false),
        ],
        "trace_edges" => vec![
            (trajectory_model::STREAM_WINDOW, Int64, true),
            ("from_key", Utf8, true),
            ("to_key", Utf8, true),
            ("from_attempt_id", Utf8, true),
            ("to_scope", Utf8, true),
            ("to_source_ns", Utf8, true),
            ("to_trace_id", Utf8, true),
            ("to_run_id", Utf8, true),
            ("to_attempt_id", Utf8, true),
            ("event_id", Utf8, true),
            ("revision", Int64, true),
            ("incarnation", Utf8, true),
            ("partition", Int64, true),
            ("batch_seq", Int64, true),
            ("ordinal", Int64, true),
            ("run_id", Utf8, false),
            ("kind", Utf8, false),
            ("from_id", Utf8, false),
            ("to_id", Utf8, false),
            ("start_time", time.clone(), true),
            ("end_time", time, true),
            ("status", Utf8, true),
            ("retry_of", Utf8, true),
        ],
        _ => unreachable!(),
    };
    fields.extend(
        cols.into_iter()
            .map(|(n, t, nullable)| Field::new(n, t, nullable)),
    );
    if name == "events" {
        let link = DataType::Struct(
            [
                ("kind", false),
                ("scope", true),
                ("source_ns", true),
                ("trace_id", false),
                ("run_id", false),
                ("attempt_id", true),
            ]
            .into_iter()
            .map(|(name, optional)| Field::new(name, Utf8, optional))
            .collect(),
        );
        fields.push(Field::new(
            "links",
            DataType::List(Arc::new(Field::new("item", link, false))),
            true,
        ));
    }
    if matches!(name, "events" | "runs") {
        for (field, ty) in [
            ("document", Utf8),
            ("cost_units", Int64),
            ("cost_currency", Utf8),
            ("cost_scale", Int64),
            ("thread_id", Utf8),
            ("turn_id", Utf8),
            ("user_id", Utf8),
            ("total_tokens", DataType::UInt64),
            (
                "messages",
                DataType::List(Arc::new(Field::new(
                    "item",
                    DataType::Struct(
                        vec![
                            Field::new("id", Utf8, false),
                            Field::new("role", Utf8, false),
                            Field::new(
                                "content_path",
                                DataType::List(Arc::new(Field::new("item", Utf8, false))),
                                true,
                            ),
                        ]
                        .into(),
                    ),
                    false,
                ))),
            ),
            ("payload_ref", Utf8),
        ] {
            fields.push(Field::new(field, ty, true));
        }
    }
    if matches!(name, "events" | "raw_receipts") {
        fields.extend([
            Field::new("incarnation", Utf8, false),
            Field::new("partition", Int64, false),
            Field::new("batch_seq", Int64, false),
            Field::new("ordinal", Int64, false),
        ]);
    }
    Arc::new(Schema::new(fields))
}

fn indexed_columns(name: &str) -> &'static [&'static str] {
    match name {
        trajectory_model::TURN_SUMMARIES => &["thread_id", "start_time", "turn_id"],
        trajectory_model::TRACE_SUMMARIES => &["trace_id", "start_time", "status"],
        trajectory_model::ACTIVITY => &["trace_id", "user_id", "window_epoch_s"],
        trajectory_model::PAYLOAD_BINDINGS => {
            &["run_key", "identity_key", "domain_id", "payload_ref"]
        }
        monitor::EXPORTS => &["subject_key", "execution_key"],
        monitor::TABLE => &["evaluation_key", "run_id"],
        trajectory_model::CONTRIBUTIONS => &["trace_id", "thread_id", "user_id", "window_epoch_s"],
        trajectory_model::REPLAY => &["trace_id", "replay_key"],
        trajectory_model::experiment::MEMBERSHIP => &[
            "identity_key",
            "dataset_id",
            "example_id",
            "experiment_id",
            "subject_key",
        ],
        trajectory_model::experiment::CURRENT_FEEDBACK => &[
            "identity_key",
            "subject_key",
            "feedback_key",
            "feedback_id",
            "revision",
            "score",
            "value_number",
            "value_text",
            "value_bool",
        ],
        trajectory_model::experiment::TABLE => &["dataset_id", "identity_key", "feedback_key"],
        "runs" => &[
            "trace_id",
            "run_id",
            "start_order_key",
            "status_order_key",
            "oldest_order_key",
            "root_newest_key",
            "root_oldest_key",
            trajectory_model::STREAM_WINDOW,
        ],
        "trace_edges" => &[
            "trace_id",
            "from_id",
            "to_id",
            "from_key",
            "to_key",
            trajectory_model::STREAM_WINDOW,
        ],
        "events" => &["trace_id", "identity_key"],
        _ => &[],
    }
}

async fn seal(
    storage: &Storage,
    uri: &str,
    name: &str,
    previous: Option<&TableVersion>,
    remove: Option<Expr>,
    rows: Vec<Value>,
) -> Result<TableVersion> {
    let indexed = indexed_columns(name);
    if let Some(table) = previous
        && remove.is_none()
        && rows.is_empty()
    {
        if indexed.is_empty() {
            return Ok(table.clone());
        }
        let dataset = indexes::index_columns(open(storage, table).await?, indexed).await?;
        return Ok(TableVersion {
            uri: table.uri.clone(),
            version: dataset.version_id(),
        });
    }
    let schema = schema(name);
    let mut decoder = arrow_json::ReaderBuilder::new(schema.clone()).build_decoder()?;
    let mut batches = Vec::new();
    for part in rows.chunks(1024) {
        decoder.serialize(part)?;
        if let Some(batch) = decoder.flush()? {
            batches.push(Ok(batch));
        }
    }
    if batches.is_empty() {
        batches.push(Ok(RecordBatch::new_empty(schema.clone())));
    }

    let params = write_params(storage);
    let dataset = if let Some(table) = previous {
        let mut ds = Arc::new(open(storage, table).await?);
        if let Some(expr) = remove {
            let deleted = DeleteBuilder::from_expr(ds.clone(), expr)
                .execute_uncommitted()
                .await?;
            ds = Arc::new(
                CommitBuilder::new(ds)
                    .with_detached(true)
                    .execute(deleted.transaction)
                    .await?,
            );
        }
        if !rows.is_empty() {
            let append = WriteParams {
                mode: WriteMode::Append,
                ..params
            };
            let txn = InsertBuilder::new(ds.clone())
                .with_params(&append)
                .execute_uncommitted(
                    batches
                        .into_iter()
                        .collect::<std::result::Result<Vec<_>, arrow_schema::ArrowError>>()?,
                )
                .await?;
            ds = Arc::new(
                CommitBuilder::new(ds)
                    .with_detached(true)
                    .execute(txn)
                    .await?,
            );
        }
        ds.as_ref().clone()
    } else {
        Dataset::write(RecordBatchIterator::new(batches, schema), uri, Some(params)).await?
    };
    let dataset = if indexed.is_empty() {
        dataset
    } else {
        indexes::index_columns(dataset, indexed).await?
    };
    Ok(TableVersion {
        uri: previous.map(|t| t.uri.as_str()).unwrap_or(uri).to_owned(),
        version: dataset.version_id(),
    })
}
fn write_params(storage: &Storage) -> WriteParams {
    WriteParams {
        store_params: Some(ObjectStoreParams {
            storage_options_accessor: Some(Arc::new(StorageOptionsAccessor::with_static_options(
                storage.options(),
            ))),
            ..Default::default()
        }),
        ..Default::default()
    }
}
async fn open(storage: &Storage, table: &TableVersion) -> Result<Dataset> {
    Ok(DatasetBuilder::from_uri(&table.uri)
        .with_version(table.version)
        .with_storage_options(storage.options())
        .load()
        .await?)
}
async fn read_rows(
    storage: &Storage,
    table: &TableVersion,
    columns: &[&str],
    filter: Option<Expr>,
) -> Result<Vec<Value>> {
    let dataset = open(storage, table).await?;
    let mut scan = dataset.scan();
    if !columns.is_empty() {
        scan.project(columns)?;
    }
    if let Some(expr) = filter {
        scan.filter_expr(expr).with_row_address();
    }
    let batch = scan.try_into_batch().await?;
    let mut writer = arrow_json::ArrayWriter::new(Vec::new());
    writer.write(&batch)?;
    writer.finish()?;
    Ok(serde_json::from_slice(&writer.into_inner())?)
}

async fn stage_lexical(storage: &Storage, manifest: &mut Tables, compact: bool) -> Result<()> {
    if trajectory_model::setting("TRAJECTORY_LEXICAL_SIDECAR", "off") == "on" {
        let table = manifest
            .get_mut("runs")
            .context("missing runs projection")?;
        let dataset = indexes::index_json(open(storage, table).await?, compact).await?;
        table.version = dataset.version_id();
    }
    Ok(())
}

fn run_key(row: &Value) -> (&str, &str, &str) {
    (
        row["source_ns"].as_str().unwrap(),
        row["trace_id"].as_str().unwrap(),
        row["run_id"].as_str().unwrap(),
    )
}

fn assign_revisions(runs: &mut [Value], previous: &[Value], release: i64) {
    let previous: BTreeMap<_, _> = previous.iter().map(|row| (run_key(row), row)).collect();
    for run in runs {
        let revision = previous
            .get(&run_key(run))
            .filter(|old| old["fact_digest"] == run["fact_digest"])
            .and_then(|old| old["revision"].as_i64())
            .unwrap_or(release);
        run["revision"] = Value::from(revision);
    }
}

/// Compare rows by their stable logical key, then delete changed or removed rows
/// by physical address in the exact predecessor manifest we scanned.
fn changes(
    old: Vec<Value>,
    new: Vec<Value>,
    key_fields: &[&str],
    optional_fields: &[&str],
) -> Result<(Option<Expr>, Vec<Value>)> {
    if old.is_empty() {
        return Ok((None, new));
    }
    let key = |row: &Value| -> Result<Vec<String>> {
        let mut key = key_fields
            .iter()
            .map(|field| {
                row[*field]
                    .as_str()
                    .map(str::to_owned)
                    .context("missing projection key")
            })
            .collect::<Result<Vec<_>>>()?;
        key.extend(
            optional_fields
                .iter()
                .map(|field| row[*field].as_str().unwrap_or_default().to_owned()),
        );
        Ok(key)
    };
    let mut previous = BTreeMap::new();
    for mut row in old {
        let addr = row
            .as_object_mut()
            .context("expected row")?
            .remove("_rowaddr")
            .and_then(|v| v.as_u64())
            .context("missing predecessor row address")?;
        previous.insert(key(&row)?, (row, addr));
    }
    let mut remove = vec![];
    let mut insert = vec![];
    for mut row in new {
        row.as_object_mut()
            .context("expected row")?
            .retain(|_, v| !v.is_null());
        if let Some((old, addr)) = previous.remove(&key(&row)?) {
            if old == row {
                continue;
            }
            remove.push(lit(addr));
        }
        insert.push(row);
    }
    remove.extend(previous.into_values().map(|(_, addr)| lit(addr)));
    Ok((
        (!remove.is_empty()).then(|| col("_rowaddr").in_list(remove, false)),
        insert,
    ))
}

/// Rebuildable hints. Only advance the cached predecessor after fenced publication.
#[derive(Default)]
pub struct WriterState {
    compact: bool,
    at: Option<i64>,
    windows: windows::Windows,
    latency: latency::Histogram,
}

impl WriterState {
    pub fn request_compaction(&mut self) {
        self.compact = true;
    }
}

pub async fn project_once(
    catalog: &Catalog,
    journal: &dyn Journal,
    storage: &Storage,
    state: &mut WriterState,
) -> Result<Option<i64>> {
    let compact = std::mem::take(&mut state.compact);
    loop {
        match stage(catalog, journal, storage, state, compact).await {
            Err(err) if err.is::<trajectory_catalog::IdentityEpochChanged>() => {
                state.at = None;
            }
            result => return result,
        }
    }
}

async fn stage(
    catalog: &Catalog,
    journal: &dyn Journal,
    storage: &Storage,
    state: &mut WriterState,
    compact: bool,
) -> Result<Option<i64>> {
    let Some(claim) = catalog
        .claim_with_identity_epoch(compact, indexes::tiered()?)
        .await?
    else {
        return Ok(None);
    };
    let mut previous = if claim.predecessor > 0 {
        Some(catalog.release(Some(claim.predecessor)).await?)
    } else {
        None
    };
    let root = catalog.1.object(&format!("releases/{}", claim.id));
    // This process already validated the schemas in its own fenced release.
    // A restart or a different predecessor reopens the pinned tables.
    if let Some(r) = previous.as_mut()
        && state.at != Some(claim.predecessor)
        && TABLES.iter().all(|name| r.tables.contains_key(*name))
    {
        for name in [
            "runs",
            "events",
            "trace_edges",
            trajectory_model::experiment::TABLE,
        ] {
            let Some(table) = r.tables.get(name) else {
                continue;
            };
            let destination = format!("s3://{}/{root}/{name}.lance", storage.bucket);
            if let Some(upgraded) =
                schema_upgrade::upgrade(name, &catalog.1, storage, destination, table).await?
            {
                r.tables.insert(name.into(), upgraded);
            }
        }
    }
    if claim.refresh_event_index
        && let Some(events) = previous.as_mut().and_then(|r| r.tables.get_mut("events"))
    {
        let ds = indexes::seal_identities(open(storage, events).await?, true).await?;
        events.version = ds.version_id();
    }
    let tables = previous.as_ref().map(|r| &r.tables);
    // A complete projection and its journal cut suffice to resume, including
    // releases published before or after the legacy page-directory format.
    let incremental =
        tables.is_some_and(|tables| TABLES.iter().all(|name| tables.contains_key(*name)));
    if compact && let Some(release) = previous.as_ref().filter(|_| incremental) {
        let mut manifest = compaction::compact_tables(catalog, storage, &release.tables).await?;
        if !manifest.contains_key(trajectory_model::CONTRIBUTIONS) {
            contributions::bootstrap(storage, &root, &mut manifest).await?;
        }
        if !manifest.contains_key(trajectory_model::REPLAY) {
            replay::bootstrap(storage, &root, &mut manifest).await?;
        }
        activity::bootstrap(storage, &root, &mut manifest).await?;
        trace_summaries::bootstrap(storage, &root, &mut manifest).await?;
        if !manifest.contains_key(trajectory_model::TURN_SUMMARIES) {
            turn_summaries::stage(storage, &root, None, &Default::default(), &mut manifest).await?;
        }
        experiment_winners::bootstrap(storage, &root, &mut manifest).await?;
        payload_bindings::bootstrap(catalog, storage, &root, &mut manifest).await?;
        stage_lexical(storage, &mut manifest, true).await?;
        trajectory_model::crash_checkpoint("after-staging");
        let id = catalog.publish(&claim, &manifest).await?;
        trajectory_model::crash_checkpoint("after-publish");
        return Ok(Some(id));
    }
    let mut rebuild_latency = false;
    if incremental && state.at != Some(claim.predecessor) {
        let tables = tables.unwrap();
        state.latency = latency::Histogram::restore(
            &read_rows(storage, &tables["runs"], &["start_time", "end_time"], None).await?,
        )?;
        let sealed = read_rows(
            storage,
            &tables[LATENCY],
            &["window_epoch_s", "mapping", "buckets", "sample_count"],
            None,
        )
        .await?;
        state.latency.restore_empty(
            &sealed
                .iter()
                .filter(|row| row["sample_count"] == 0)
                .cloned()
                .collect::<Vec<_>>(),
        )?;
        rebuild_latency = !state.latency.matches_sealed(&sealed);
        state.windows = windows::Windows::restore(
            &read_rows(
                storage,
                &tables["trace_edges"],
                &["kind", "end_time", "status"],
                None,
            )
            .await?,
        )?;
    } else if !incremental {
        *state = WriterState::default();
    }
    state.at = None;
    let starts = if incremental {
        claim.previous_cut
    } else {
        [1, 1]
    };
    let mut batches = Vec::new();
    for (p, start) in starts.into_iter().enumerate() {
        if start < claim.cut[p] {
            batches.extend(journal.read_range(p as i16, start..claim.cut[p]).await?);
        }
    }
    let project = &catalog.1.project;
    let (observations, traces) = batches
        .into_iter()
        .partition(|b| b.protocol == trajectory_model::experiment::PROTOCOL);
    let observations = experiments::decode(project, observations)?;
    let (raw, incoming) = projection::decode(project, traces)?;
    let incoming = if incremental {
        projection::winning_updates(&catalog.1, storage, &tables.unwrap()["events"], incoming)
            .await?
    } else {
        incoming
    };
    let touched: HashSet<_> = incoming.iter().map(|f| f.event.trace_id.as_str()).collect();
    let (prior_events, mut prior_runs, prior_edges) = if let Some(t) =
        tables.filter(|_| incremental && !touched.is_empty())
    {
        let filter = col("trace_id").in_list(touched.into_iter().map(lit).collect(), false);
        let prior_runs = read_rows(storage, &t["runs"], &[], Some(filter)).await?;
        if prior_runs.is_empty() {
            (vec![], prior_runs, vec![])
        } else {
            let existing = prior_runs
                .iter()
                .map(|r| r["trace_id"].as_str().context("missing trace ID"))
                .collect::<Result<HashSet<_>>>()?;
            let filter = col("trace_id").in_list(existing.into_iter().map(lit).collect(), false);
            let (events, edges) = tokio::try_join!(
                read_rows(storage, &t["events"], &[], Some(filter.clone())),
                read_rows(storage, &t["trace_edges"], &[], Some(filter))
            )?;
            (events, prior_runs, edges)
        }
    } else {
        (vec![], vec![], vec![])
    };
    let [events, mut runs, edges] = projection::fold(&catalog.1, incoming, &prior_events)?;
    if !incremental && let Some(t) = tables {
        prior_runs = read_rows(storage, &t["runs"], &[], None).await?;
    }
    assign_revisions(&mut runs, &prior_runs, claim.predecessor + 1);
    let previous_replay = tables
        .filter(|_| incremental)
        .and_then(|t| t.get(trajectory_model::REPLAY));
    let replay_nodes = (!incremental || previous_replay.is_some())
        .then(|| replay::nodes(&runs, &edges))
        .transpose()?;
    if let Some(t) = tables.filter(|_| incremental && !prior_runs.is_empty()) {
        let run_windows = repair::Stream::RunLatency.changed_windows(&prior_runs, &runs);
        let attempt_windows = repair::Stream::ToolErrors.changed_windows(&prior_edges, &edges);
        let (latency_base, error_base) = tokio::try_join!(
            repair::members(
                storage,
                &t["runs"],
                &run_windows,
                &["start_time", "end_time"]
            ),
            repair::members(
                storage,
                &t["trace_edges"],
                &attempt_windows,
                &["kind", "status", "end_time"]
            )
        )?;
        state.latency.reset_windows(&run_windows, &latency_base)?;
        state.windows.reset_windows(&attempt_windows, &error_base)?;
    }
    let (window_filter, windows) = state.windows.change(project, &prior_edges, &edges)?;
    let change = state
        .latency
        .change(project, if incremental { &prior_runs } else { &[] }, &runs);
    let (mut latency_filter, mut quantiles) = match change {
        Ok(change) => change,
        Err(_) if incremental => {
            let old = &tables.context("missing predecessor")?["runs"];
            state.latency = latency::Histogram::restore(
                &read_rows(storage, old, &["start_time", "end_time"], None).await?,
            )?;
            rebuild_latency = true;
            state.latency.change(project, &prior_runs, &runs)?
        }
        Err(e) => return Err(e),
    };
    if !incremental && let Some(previous) = tables.and_then(|t| t.get(LATENCY)) {
        // A full rewrite also carries previously published empty windows across the cut.
        state
            .latency
            .restore_empty(&read_rows(storage, previous, &["window_epoch_s"], None).await?)?;
        rebuild_latency = true;
    }
    if rebuild_latency {
        latency_filter = None;
        quantiles = state.latency.snapshot(project)?;
    }
    let table = |name: &str| {
        if incremental && !(name == LATENCY && rebuild_latency) {
            tables.and_then(|t| t.get(name))
        } else {
            None
        }
    };
    if !incremental {
        prior_runs.clear();
    }
    // These are the traces already present at the exact predecessor, found while
    // folding incoming facts. New traces can append their replay rows directly.
    let existing: std::collections::BTreeSet<_> = prior_runs
        .iter()
        .filter_map(|row| row["trace_id"].as_str())
        .collect();
    let existing = (!existing.is_empty())
        .then(|| col("trace_id").in_list(existing.into_iter().map(lit).collect(), false));
    let previous_contributions = table(trajectory_model::CONTRIBUTIONS);
    let contributions = if previous_contributions.is_some() || !incremental {
        Some((
            trajectory_model::CONTRIBUTIONS,
            existing.clone(),
            contributions::rows(&runs)?,
        ))
    } else {
        None
    };
    let activity = if table(trajectory_model::ACTIVITY).is_some() || !incremental {
        Some((
            trajectory_model::ACTIVITY,
            activity::retractions(&prior_runs),
            activity::rows(&runs)?,
        ))
    } else {
        None
    };
    let trace_summaries = if table(trajectory_model::TRACE_SUMMARIES).is_some() || !incremental {
        Some((
            trajectory_model::TRACE_SUMMARIES,
            existing.clone(),
            trace_summaries::rows(&runs)?,
        ))
    } else {
        None
    };
    let replay = if let Some(nodes) = replay_nodes {
        let (remove, insert) = replay::delta(storage, previous_replay, existing, nodes).await?;
        Some((trajectory_model::REPLAY, remove, insert))
    } else {
        None
    };
    let previous_bindings = table(trajectory_model::PAYLOAD_BINDINGS);
    let bindings = if previous_bindings.is_some() || !incremental {
        let (remove, rows) =
            payload_bindings::delta(catalog, storage, previous_bindings, &prior_events, &events)
                .await?;
        Some((trajectory_model::PAYLOAD_BINDINGS, remove, rows))
    } else {
        None
    };
    let affected_threads = prior_runs
        .iter()
        .chain(&runs)
        .filter_map(|row| row["thread_id"].as_str().map(str::to_owned))
        .collect();
    let (event_delete, events) = changes(
        prior_events,
        events,
        &["source_ns", "trace_id", "event_id"],
        &[],
    )?;
    let (run_delete, runs) = changes(prior_runs, runs, &["source_ns", "trace_id", "run_id"], &[])?;
    let (edge_delete, edges) = changes(
        prior_edges,
        edges,
        &[
            "source_ns",
            "trace_id",
            "run_id",
            "kind",
            "from_id",
            "to_id",
        ],
        &["from_key", "to_key"],
    )?;
    let mut output = vec![
        ("raw_receipts", None, raw),
        ("events", event_delete, events),
        ("runs", run_delete, runs),
        ("trace_edges", edge_delete, edges),
        (TOOL_ERRORS, window_filter, windows),
        (LATENCY, latency_filter, quantiles),
    ];
    output.extend(contributions);
    output.extend(activity);
    output.extend(trace_summaries);
    output.extend(bindings);
    output.extend(replay);
    let experiment_table = trajectory_model::experiment::TABLE;
    if !observations.is_empty() || table(experiment_table).is_some() {
        use experiment_winners::Projection;
        for projection in [Projection::Feedback, Projection::Membership] {
            let name = projection.table();
            let (remove, winners) = experiment_winners::delta(
                projection,
                storage,
                table(name),
                table(experiment_table),
                &observations,
            )
            .await?;
            output.push((name, remove, winners));
        }
        output.push((experiment_table, None, observations));
    }
    let datasets = futures::future::try_join_all(output.into_iter().map(|(name, remove, rows)| {
        let uri = format!("s3://{}/{root}/{name}.lance", storage.bucket);
        async move {
            Ok::<_, anyhow::Error>((
                name.to_string(),
                seal(storage, &uri, name, table(name), remove, rows).await?,
            ))
        }
    }));
    let mut manifest: Tables = datasets.await?.into_iter().collect();
    if !manifest.contains_key(trajectory_model::CONTRIBUTIONS) {
        contributions::bootstrap(storage, &root, &mut manifest).await?;
    }
    if !manifest.contains_key(trajectory_model::REPLAY) {
        replay::bootstrap(storage, &root, &mut manifest).await?;
    }
    activity::bootstrap(storage, &root, &mut manifest).await?;
    trace_summaries::bootstrap(storage, &root, &mut manifest).await?;
    turn_summaries::stage(
        storage,
        &root,
        table(trajectory_model::TURN_SUMMARIES),
        &affected_threads,
        &mut manifest,
    )
    .await?;
    payload_bindings::bootstrap(catalog, storage, &root, &mut manifest).await?;
    stage_lexical(storage, &mut manifest, false).await?;
    trajectory_model::crash_checkpoint("after-staging");
    let id = catalog.publish(&claim, &manifest).await?;
    trajectory_model::crash_checkpoint("after-publish");
    state.at = Some(id);
    Ok(Some(id))
}
