# Stage D · MemWAL receipt-position trial

**E7 · MemWAL is not ready for the MVP journal.** On 24 November 2026, both writers completed their durable puts and a separate reader recovered every request. Lance 14.0.3 returned the same writer-local ranges for two different physical layouts. Step 12 stopped at the per-request position check.

## Step 12 qualification

Stage D requires the catalog to register the physical WAL coverage of each durable `ShardWriter::put` before ingest acknowledges the request. The producer receipt and the WAL position belong to separate coordinate systems. The plan specifies a stop at step 12 if MemWAL cannot supply a durable position per request. [Stage D eligibility check and disposition](Agent_Trajectory_MVP_Implementation_Plan_v0.5.md#stage-d--memwal-as-the-second-journal)

## Reproduce the trial

Run `make infra-up && make test-stage-d` with the host Rust prerequisites. The trial uses the pinned Lance 14.0.3 crate and the development MinIO bucket. Each execution uses two fresh shard UUIDs. For each shard, one process writes two labelled requests, a successor writes a third, and an independent reader opens the WAL. The first shard groups the two puts into a single flush. The second shard awaits each durable put separately. Both writers exit immediately after successful puts without requesting an additional flush.

The reader enumerates retained entries and checks each request ID, writer epoch, entry position and batch offset. This scan provides an independent observation of where the requests landed. The test command succeeds when it reproduces the pinned API behavior.

## Observed on MinIO

The trial ran on Linux x86-64 with Rust 1.96.0 and MinIO `RELEASE.2025-10-15T17-29-55Z`. Four runs on fresh shards produced the same locations. Each location gives the physical WAL entry and the zero-based batch offset inside it.

| Request | Writer epoch | Range returned by both runs | Grouped replay location | Separate replay location |
| --- | ---: | --- | --- | --- |
| A1 | 1 | `0..1` | entry 1, offset 0 | entry 1, offset 0 |
| A2 | 1 | `1..2` | entry 1, offset 1 | entry 2, offset 0 |
| B1 | 2 | `0..1` | entry 3, offset 0 | entry 4, offset 0 |

A2 has the same epoch and returned range in both layouts. Its physical location depends on flush grouping. The successor also reuses A1’s local range for B1. Reading request IDs from the retained WAL distinguished the layouts after the fact.

## What the pinned API provides

- Durable `ShardWriter::put` waits for WAL persistence. Its `WriteResult` contains one field, `batch_positions`, assigned by the pending queue within the writer. [WriteResult definition](https://github.com/lance-format/lance/blob/c7dc014f1e722ad7dcc9a731991e4f33bb8852bb/rust/lance/src/dataset/mem_wal/write.rs#L1284-L1290) · [Durable put implementation](https://github.com/lance-format/lance/blob/c7dc014f1e722ad7dcc9a731991e4f33bb8852bb/rust/lance/src/dataset/mem_wal/write.rs#L3687-L3730)
- The durability watcher returns `Result<()>`. The writer's WAL statistics expose a shard-wide hint for the next entry. Neither operation links a particular request to its persisted entry and batch offset. [Watcher](https://github.com/lance-format/lance/blob/c7dc014f1e722ad7dcc9a731991e4f33bb8852bb/rust/lance/src/dataset/mem_wal/wal.rs#L279-L285) · [Position hint](https://github.com/lance-format/lance/blob/c7dc014f1e722ad7dcc9a731991e4f33bb8852bb/rust/lance/src/dataset/mem_wal/wal.rs#L1188-L1196)
- The lower-level `WalAppender::append` returns an entry position for its flush. `ShardWriter` owns its appender and exposes the writer-level result to the caller. [WalAppendResult](https://github.com/lance-format/lance/blob/c7dc014f1e722ad7dcc9a731991e4f33bb8852bb/rust/lance/src/dataset/mem_wal/wal.rs#L1111-L1120) · [ShardWriter](https://github.com/lance-format/lance/blob/c7dc014f1e722ad7dcc9a731991e4f33bb8852bb/rust/lance/src/dataset/mem_wal/write.rs#L2752-L2762)

## Stage disposition

The segment journal remains the default. Steps 13 and 14 were skipped under the step 12 stop rule, so the MemWAL results for E1–E6, stale-writer fencing, cleanup dry run and comparative performance are unmeasured. The next planned work is step 15 on the segment journal. Revisit the trial when the writer can associate a durable put with its physical entry and batch range across group commit and restart.
