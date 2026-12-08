//! Incremental per-trace Arrow snapshots backed by the immutable journal cut.
use super::*;
use arc_swap::ArcSwapOption;
use datafusion::datasource::MemTable;
use std::collections::BTreeMap;
use trajectory_journal::{Journal, SegmentJournal};
use trajectory_writer::{
    projection::{self, Fact},
    schema,
};

const NAMES: [&str; 6] = [
    "raw_receipts",
    "events",
    "runs",
    "trace_edges",
    trajectory_model::REPLAY,
    trajectory_model::CONTRIBUTIONS,
];
const MAX_SEQ: i64 = i32::MAX as i64;

#[derive(Default, Clone)]
struct Shard {
    winners: Vec<Value>,
    tables: [Vec<RecordBatch>; 6],
}
#[derive(Default)]
pub(super) struct Arena {
    published: ArcSwapOption<Generation>,
    update: tokio::sync::Mutex<()>,
}

struct Generation {
    cut: [i64; 2],
    shards: BTreeMap<String, Arc<Shard>>,
}
fn columnar(name: &str, rows: &[Value]) -> Result<Vec<RecordBatch>> {
    let mut decoder = arrow_json::ReaderBuilder::new(schema(name)).build_decoder()?;
    let mut batches = vec![];
    for chunk in rows.chunks(1024) {
        decoder.serialize(chunk)?;
        if let Some(batch) = decoder.flush()? {
            batches.push(batch);
        }
    }
    Ok(batches)
}
impl Gateway {
    pub(super) async fn pin(&self, id: Option<i64>) -> Result<Release> {
        if id.is_none_or(|n| n > 0) {
            return self.catalog.release(id).await;
        }
        ensure!(
            trajectory_model::setting("TRAJECTORY_HOT_ARENA", "off") == "on",
            "live arena disabled"
        );
        let heads: Vec<i64> =
            sqlx::query_scalar("SELECT next_batch FROM source_head ORDER BY partition")
                .fetch_all(&self.catalog.0)
                .await?;
        ensure!(
            heads.len() == 2 && heads.iter().all(|n| (1..=MAX_SEQ).contains(n)),
            "unsupported arena cut"
        );
        let latest = -((heads[0] << 31) | heads[1]);
        let id = id.filter(|n| *n != 0).unwrap_or(latest);
        let seq = id.checked_neg().context("invalid cut")?;
        ensure!(
            (1..=heads[0]).contains(&(seq >> 31)) && (1..=heads[1]).contains(&(seq & MAX_SEQ)),
            "unknown arena cut"
        );
        Ok(Release {
            id,
            tables: Default::default(),
        })
    }
    pub(super) async fn live_context(
        &self,
        id: i64,
        trace: Option<&str>,
    ) -> Result<SessionContext> {
        let target = [(-id) >> 31, (-id) & MAX_SEQ];
        let generation = self.arena.published.load_full();
        if let Some(current) = generation.filter(|g| g.cut == target) {
            return self.arena_view(&current, trace, 0);
        }
        // Only one publisher may advance the cached journal frontier. Readers of
        // the published generation can construct their views throughout replay.
        let update = self.arena.update.lock().await;
        let base = self.arena.published.load_full();
        if let Some(current) = base.as_ref().filter(|g| g.cut == target) {
            drop(update);
            return self.arena_view(current, trace, 0);
        }
        let before = base.as_ref().map_or([1, 1], |g| g.cut);
        let extends = target.iter().zip(before).all(|(end, start)| *end >= start);
        let start = if extends { before } else { [1, 1] };
        let mut shards = base
            .filter(|_| extends)
            .map_or_else(BTreeMap::new, |g| g.shards.clone());
        let journal = SegmentJournal::new(self.catalog.clone(), &self.storage)?;
        let mut changes: BTreeMap<String, (Vec<Value>, Vec<Fact>)> = BTreeMap::new();
        for p in 0..2 {
            let mut first = start[p];
            while first < target[p] {
                let end = (first + 128).min(target[p]);
                let mut batches = journal.read_range(p as i16, first..end).await?;
                batches.retain(|b| b.protocol != trajectory_model::experiment::PROTOCOL);
                let (raw, facts) = projection::decode(&self.catalog.1.project, batches)?;
                for (row, fact) in raw.into_iter().zip(facts) {
                    let group = changes.entry(fact.event.trace_id.clone()).or_default();
                    group.0.push(row);
                    group.1.push(fact);
                }
                first = end;
            }
        }
        let rebuilt = changes.len();
        for (trace, (raw, facts)) in changes {
            let old = shards.get(&trace);
            let [events, mut runs, edges] = projection::fold(
                &self.catalog.1,
                facts,
                old.map_or(&[][..], |s| &s.winners[..]),
            )?;
            // A live revision is a content generation. Replaying a cut after eviction
            // reproduces it independently of the order in which clients pinned views.
            for run in &mut runs {
                let digest = run["fact_digest"]
                    .as_str()
                    .context("missing live fact digest")?;
                let generation = i64::from_str_radix(&digest[..15], 16)?;
                run["revision"] = Value::from(generation);
            }
            let mut raw_batches = old.map(|s| s.tables[0].clone()).unwrap_or_default();
            raw_batches.extend(columnar(NAMES[0], &raw)?);
            let tables = [
                raw_batches,
                columnar(NAMES[1], &events)?,
                columnar(NAMES[2], &runs)?,
                columnar(NAMES[3], &edges)?,
                columnar(NAMES[4], &trajectory_writer::replay_nodes(&runs, &edges)?)?,
                columnar(NAMES[5], &trajectory_writer::contributions::rows(&runs)?)?,
            ];
            shards.insert(
                trace,
                Arc::new(Shard {
                    tables,
                    winners: events,
                }),
            );
        }
        let capacity: usize =
            trajectory_model::setting("TRAJECTORY_ARENA_TRACES", "4096").parse()?;
        let generation = Arc::new(Generation {
            cut: target,
            shards,
        });
        if extends {
            self.arena
                .published
                .store((generation.shards.len() <= capacity).then(|| generation.clone()));
        }
        drop(update);
        self.arena_view(&generation, trace, rebuilt)
    }

    fn arena_view(
        &self,
        generation: &Generation,
        trace: Option<&str>,
        rebuilt: usize,
    ) -> Result<SessionContext> {
        let shards = &generation.shards;
        let lookup = std::time::Instant::now();
        let named = trace.and_then(|key| shards.get(key));
        let lookup_ns = lookup.elapsed().as_nanos();
        let materialize = std::time::Instant::now();
        let ctx = SessionContext::new_with_config(
            SessionConfig::new().with_default_catalog_and_schema("datafusion", "trajectory"),
        );
        for f in ctx.state().table_functions().keys() {
            ctx.deregister_udtf(f);
        }
        let tracing = std::env::var_os("TRAJECTORY_ARENA_TRACE").is_some();
        let mut view_ns = 0;
        for (i, name) in NAMES.iter().enumerate() {
            let start = tracing.then(std::time::Instant::now);
            let mut batches = if trace.is_some() {
                named
                    .map(|shard| shard.tables[i].clone())
                    .unwrap_or_default()
            } else {
                shards
                    .values()
                    .flat_map(|shard| shard.tables[i].iter().cloned())
                    .collect::<Vec<_>>()
            };
            if batches.is_empty() {
                batches.push(RecordBatch::new_empty(schema(name)));
            }
            let table = Arc::new(MemTable::try_new(schema(name), vec![batches])?);
            if let Some(start) = start {
                view_ns += start.elapsed().as_nanos();
            }
            self.register_projection(&ctx, name, table)?;
        }
        if tracing {
            eprintln!(
                "arrow_arena cut={:?} traces={} selection={} rebuilt={rebuilt} lookup_ns={lookup_ns} arrow_view_ns={view_ns} materialize_ns={}",
                generation.cut,
                shards.len(),
                if trace.is_some() { "trace" } else { "all" },
                materialize.elapsed().as_nanos()
            );
        }
        Ok(ctx)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use sqlx::postgres::PgPoolOptions;
    use std::time::Duration;

    fn generation(cut: [i64; 2], token: &str) -> Result<Arc<Generation>> {
        let mut shard = Shard::default();
        shard.tables[0] = columnar(
            "raw_receipts",
            &[json!({
                "project_id":"p", "source_ns":"native", "trace_id":"trace",
                "event_id":"event", "protocol":"native", "batch_token":token, "evidence_ref":"receipt",
                "incarnation":"first", "partition":0, "batch_seq":cut[0]-1, "ordinal":0
            })],
        )?;
        Ok(Arc::new(Generation {
            cut,
            shards: BTreeMap::from([("trace".to_owned(), Arc::new(shard))]),
        }))
    }

    #[tokio::test]
    async fn published_views_keep_original_arrow_arrays_during_update_and_eviction() -> Result<()> {
        let gateway = Gateway {
            session: Default::default(),
            arena: Default::default(),
            pinned: Default::default(),
            point_contexts: Default::default(),
            catalog: Catalog(
                PgPoolOptions::new().connect_lazy("postgres://localhost/unused")?,
                trajectory_model::Scope::parse("tenant/p")?,
            ),
            storage: Storage::from_env(),
            secret: String::new(),
        };
        let original = generation([2, 1], "before")?;
        let arrays: Vec<_> = original.shards["trace"].tables[0][0]
            .columns()
            .iter()
            .map(Arc::downgrade)
            .collect();
        gateway.arena.published.store(Some(original));

        let updating = gateway.arena.update.lock().await;
        let held = tokio::time::timeout(
            Duration::from_secs(5),
            gateway.live_context(-((2_i64 << 31) | 1), Some("trace")),
        )
        .await??;
        gateway
            .arena
            .published
            .store(Some(generation([3, 1], "after")?));
        let latest = tokio::time::timeout(
            Duration::from_secs(5),
            gateway.live_context(-((3_i64 << 31) | 1), None),
        )
        .await??;
        gateway.arena.published.store(None);
        drop(updating);

        for (ctx, token) in [(&latest, "after"), (&held, "before")] {
            let result = ctx
                .sql("select batch_token from raw_receipts")
                .await?
                .collect()
                .await?;
            assert_eq!(crate::rows(&result)?, vec![json!({"batch_token":token})]);
        }
        {
            let provider = held.table_provider("raw_receipts").await?;
            let table = provider.downcast_ref::<MemTable>().unwrap();
            let batches = table.batches[0].read().await;
            assert_eq!(arrays.len(), batches[0].num_columns());
            for (original, view) in arrays.iter().zip(batches[0].columns()) {
                assert!(Arc::ptr_eq(&original.upgrade().unwrap(), view));
            }
        }
        drop(held);
        assert!(arrays.iter().all(|array| array.upgrade().is_none()));
        Ok(())
    }
}
