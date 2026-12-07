//! Incremental per-trace Arrow snapshots backed by the immutable journal cut.
use super::*;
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
    cut: Option<[i64; 2]>,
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
        let mut arena = self.arena.lock().await;
        let before = arena.cut.unwrap_or([1, 1]);
        let extends = target.iter().zip(before).all(|(end, start)| *end >= start);
        let start = if extends { before } else { [1, 1] };
        let mut shards = if extends {
            arena.shards.clone()
        } else {
            BTreeMap::new()
        };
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
        for (i, name) in NAMES.iter().enumerate() {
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
            self.register_projection(
                &ctx,
                name,
                Arc::new(MemTable::try_new(schema(name), vec![batches])?),
            )?;
        }
        if std::env::var_os("TRAJECTORY_ARENA_TRACE").is_some() {
            eprintln!(
                "arrow_arena cut={target:?} traces={} rebuilt={rebuilt} lookup_ns={lookup_ns} materialize_ns={}",
                shards.len(),
                materialize.elapsed().as_nanos()
            );
        }
        // MemTable retains Arrow buffer references if the current arena is evicted or updated.
        let capacity: usize =
            trajectory_model::setting("TRAJECTORY_ARENA_TRACES", "4096").parse()?;
        if extends && shards.len() > capacity {
            *arena = Arena::default();
        } else if extends {
            arena.cut = Some(target);
            arena.shards = shards;
        }
        Ok(ctx)
    }
}
