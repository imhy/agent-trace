# Agent Trajectory MVP Implementation Plan v0.1

Nov 22, 2026 · Plan owner and exit-check approver: @Sergio

@Sergio approved the v0.1 goal, scope, demo script and exit checks on 24 November 2026 (Stage A, step 1).

## Goal and decisions

The MVP proves one thing: an agent sends a trace, the system stores it safely, and a second process reads the same data with SQL and as a trace tree. A repeated or late event still gives the correct answer.

Four decisions are fixed for this plan.

| Decision | Choice |
| --- | --- |
| Journal | The object-plus-catalog segment journal is built first. Lance MemWAL is built second, behind the same interface, inside this MVP. |
| User interface | Command line and SQL only. No GUI. |
| Order of work | Steps 1–16 retain their original order. Stage F implements the requested performance follow-up and records its own evidence. |
| Object storage | MinIO for all stages, including the MemWAL trial. No cloud account is needed. |

The original MVP has five stages and three milestones. Stage F extends it with steps 17–20.

&#91;embedded content: MVP roadmap · 5 stages, 3 milestones\]

Stages B and C build and harden the path on the segment journal. Stage D repeats the same tests on MemWAL.

No dates are set. Each step has a relative size (S, M or L), so the effort is visible without invented numbers. Step 16 replaces the sizes with measured values.

## Scope

The MVP is the core of gate G1 in framework v0.12, plus the first two actions of the framework's first investigation workflow, plus the journal trial that the framework calls P0S.

**In the MVP**

- Native HTTP batch and OTLP/HTTP ingest
- Durable receipts, with retry by batch token
- Two journal options behind one interface
- Sealed Lance releases, published through a PostgreSQL catalog
- Flight SQL with `AT RELEASE`, `GetTrace` with pages, and the "latest 20 failed runs" query
- One aggregate: tool errors per 5 minutes
- Crash, retry and late-event tests against a producer ledger

**Simplified in the MVP**

| Area | MVP version |
| --- | --- |
| Tenancy | One tenant, one project, two partitions |
| Authentication | One static API token mapped to the tenant and project |
| Catalog | One PostgreSQL instance. No failover test. |
| Payloads | Inline, up to a size cap. No external blob upload. |
| Aggregate repair | Recompute the affected windows from the pinned release. No fast/repair ownership. |
| Search | Status filter by scan. No text index. |
| Retention | Nothing is deleted. No segment or WAL collection. |
| Schema | One fixed schema version with field IDs. No migration. |

**Not in the MVP**

Live MemWAL reads, Arroyo, Ballista, Ray, Vortex, MCP, AI search, multi-project cut sets, deletion and legal hold, dashboards and alerts, competitor trials, and the 1 PB target.

Two of the simplifications, the single PostgreSQL instance and the missing blob upload, mean that Milestone 2 is "G1 core" and not the full G1.

## Demo script and exit checks

The MVP is done when the demo below runs from a clean machine and exit checks E1 to E6 pass on the segment journal.

**Demo script**

1. Start the local stack with one command.
2. Send native batch `B42` from the framework's parcel example. Get a receipt.
3. Send `B42` again. Get the same receipt.
4. Send one OTLP/HTTP trace.
5. Run the SQL query for the latest 20 failed runs.
6. Open trace `tr7` with `GetTrace`. See attempts `a1` and `a2`.
7. Send the late timeout event `e17`. A new release appears. The old release shows 0 failed attempts and the new release shows 1.
8. Kill the ingest process during a load run. Restart it. Compare the stored data with the ledger.
9. Switch the configuration to the MemWAL journal on a clean stack. Repeat actions 2 to 8.
10. Show the comparison table for the two journals.

**Exit checks**

| Check | Passes when |
| --- | --- |
| E1 · No lost data | Every acknowledged event is found after each kill test. The ledger match is 100%. |
| E2 · Stable receipts | The same token with the same content returns the same receipt. The same token with different content returns a conflict. |
| E3 · Whole releases only | No reader sees a half-published release during any test. |
| E4 · One truth | SQL and `GetTrace` return the same rows at the same release. |
| E5 · Late events | A late event creates a new release. The old release is unchanged and still readable. |
| E6 · Aggregate | The 5-minute error count equals the expected-answers script at the same release. |
| E7 · Second journal | E1 to E6 are run on MemWAL. Each is recorded as pass or fail, with the reason. |
| E8 · Numbers | The measurements of step 15 are recorded for both journals. |

E7 may end with "MemWAL is not ready". That is a valid MVP result, because the segment journal stays the default.

## One journal interface, two implementations

Both journals sit behind one Rust interface, so ingest, projection and the tests do not know which journal is active.

&#91;embedded content: journal architecture · 1 interface, 2 implementations\]

Ingest calls `append` and projection calls `read_range`. Neither one knows which journal is behind the interface.

The interface lives in the crate `trajectory-journal` and has four operations.

| Operation | Meaning |
| --- | --- |
| `append` | Write one accepted batch durably. Return its position: partition, incarnation and batch sequence. |
| `resolve` | Find a batch by its token and content digest after a lost reply. |
| `read_range` | Return the accepted batches of one partition between two positions, in order. |
| `fence` | Take over a partition with a higher epoch, so the old writer cannot publish. |

Five rules keep the two options equal.

- The receipt is the same in both: `(incarnation, partition, batch_seq, ordinal)`.
- The PostgreSQL catalog registers every accepted batch in both. A batch that is in storage but not registered is not accepted.
- One configuration value selects the journal for a deployment. A partition never uses both at the same time.
- Queries read sealed Lance releases in both. Live MemWAL reads stay out of the MVP.
- The same test suite runs against both journals.

## Stage A · Prepare

Stage A produces the test data and the expected answers before any service code, because there is no real data yet.

| Step | What to do | Done when | Size |
| --- | --- | --- | --- |
| 1 · MVP definition | Copy the goal, scope, demo script and exit checks from this plan into the repository. Name one owner for the plan. | The file is in the repository and the owner has approved it. | S |
| 2 · Project base | Create the Rust workspace with the crate names from framework Part II §9. Pin the latest stable Lance release (14.0.3 on 22 November 2026) with the Arrow and DataFusion versions it requires, and commit `Cargo.lock`. Add CI. Add a local stack with PostgreSQL and MinIO in Docker. Add a compile check that the pinned Lance version exposes `ShardWriter` and `WalTailer`. Check that the local object store supports the conditional writes Lance needs. | CI builds and tests every commit. The stack starts with one command. The MemWAL compile check is green, or the gap is written down. | M |
| 3 · Test data and expected answers | Write a small event generator with a fixed seed. Add the parcel example (`B42`, `e17`, `e19`) as a fixed test case. Write the producer ledger: every event sent and every receipt returned. Write an independent script that calculates the expected runs, trace trees and error counts from the generator output. | The same seed gives the same data twice. The script gives the correct answers for the parcel example, checked by hand. | M |

The compile check in step 2 costs little and finds MemWAL version problems ten steps before the MemWAL work starts. The expected-answers script must not share code with the Rust services, or both can be wrong in the same way.

## Stage B · Thin end-to-end path

Stage B builds the shortest working path from an HTTP request to a SQL answer, on the segment journal, with no failure handling yet.

| Step | What to build | Done when | Size |
| --- | --- | --- | --- |
| 4 · Catalog | PostgreSQL tables `source_head`, `receipt_batch`, `work_intent`, `segment`, `release` and `release_head`. One `publish` function that checks the writer generation and the expected previous release in one transaction. | A test publishes two releases in order. A publish with an old generation or a wrong previous release is rejected. | M |
| 5 · Journal interface and segment journal | The four-operation interface. `SegmentJournal` writes one immutable object per batch, registers it in the catalog in a short transaction, and only then acknowledges. | A batch written by one process is read back in order by another process, using only the catalog and object storage. | M |
| 6 · Ingest | One Rust service. A native batch endpoint with a batch token. OTLP/HTTP `POST /v1/traces`. Static token check and size limits. It returns a receipt after the journal confirms. | The parcel batch and one OTLP trace both return receipts and appear in `receipt_batch`. | M |
| 7 · Projection | A second Rust process. It claims an input range, normalizes events, removes duplicates by event key and folds revisions. It writes the Lance tables `raw_receipts`, `events`, `runs` and `trace_edges`, then publishes one release together with the input position. | After one run, the release holds the rows that the expected-answers script predicts for the parcel example. | L |
| 8 · Read | A Flight SQL gateway with `AT RELEASE`; without it, the latest release. `GetTrace` with page size and cursor. The "latest 20 failed runs" query from framework Part II §7.2. A small CLI client. | Demo actions 1, 2 and 4 to 6 run from the CLI. SQL and `GetTrace` agree with the expected answers. | L |

**Milestone 1 · First demo.** The happy path works end to end on the segment journal.

## Stage C · Make it correct

Stage C adds retries, crash safety and one aggregate, and ends with the core of gate G1.

| Step | What to build | Done when | Size |
| --- | --- | --- | --- |
| 9 · Retries and identity | The same token and digest returns the stored receipt. A different digest returns a conflict. Duplicate events fold to one fact. Two different events with the same content stay two. A late event creates a new revision and a new release. | Exit checks E2 and E5 pass. The parcel example shows 0, then 1, failed attempts across the two releases. | M |
| 10 · Crash tests | A test harness that kills a process at a named point and restarts it. Kill points: after the object write, after the catalog commit but before the reply, after projection staging, and after publish. On restart the projection adopts or cancels its saved intent. | Exit checks E1, E3 and E4 pass at every kill point, 20 runs each. | L |
| 11 · One aggregate | A continuous definition for tool errors per 5-minute window per project. On each new release, recompute only the windows touched by new or changed events and publish them with that release. | Exit check E6 passes, also after the late event `e17`. | M |

**Milestone 2 · G1 core on the segment journal.** Exit checks E1 to E6 pass. Two G1 items stay open for later: external blob upload and the catalog failover test.

## Stage D · MemWAL as the second journal

Stage D adds Lance MemWAL behind the same interface and compares it with the segment journal on the same tests and the same load. This is the journal trial that framework v0.12 calls P0S.

| Step | What to build | Done when | Size |
| --- | --- | --- | --- |
| 12 · MemWAL journal | `MemWalJournal` implements the four operations. `append` reserves the sequence and token in the catalog, writes through a durable `ShardWriter` put, then registers the range and acknowledges. `read_range` follows `WalTailer` and uses a saved map from batch positions to WAL positions. A buffered write never counts as accepted. Rows are keyed by position, not by run ID. | The step 5 test passes on MemWAL: a batch written by one process is read back in order by another. | L |
| 13 · Same tests, plus fencing | Run the step 9 and step 10 suites with the journal switched to MemWAL. Add the stale-writer test from framework Part IV §1: pause writer A, let writer B take a higher epoch and append, resume A, then try append and flush from A. Add a cleanup dry run: it lists the WAL entries that could be deleted and deletes nothing. WAL collection stays off in the MVP. | E1 to E6 are recorded as pass or fail on MemWAL. The stale writer cannot publish and cannot replace a valid row. The dry-run list is saved with the results. | L |
| 14 · Compare the two journals | Run the same seeded load on each journal, on a clean stack each time. Record ACK time at P50, P95 and P99, object-store requests and bytes per 1,000 events, catalog commits per second, and restart time after a kill. | One comparison table for both journals, with a written recommendation for the default. | M |

**Recorded outcome (24 November 2026).** The step 12 stop rule applied on Lance 14.0.3. E7 records that `ShardWriter::put` returns a writer-local batch range. An independent reader observed different physical locations for the same returned range under different flush groupings. The plan proceeds to step 15 on the segment journal. [Stage D receipt-position trial](Agent_Trajectory_MemWAL_Trial_v0.1.md)

**Milestone 3 · Two journals compared.**

One MemWAL question stays open after Stage D: safe, bounded WAL collection. Framework v0.12 requires it before MemWAL can be a production journal. The MVP shows only whether MemWAL can accept, fence and replay.

## Stage E · Measure and decide

Stage E turns the MVP into numbers and one decision record.

| Step | What to do | Done when | Size |
| --- | --- | --- | --- |
| 15 · Measure | Run the demo script as a timed test at a small fixed load. The agreed load is 1,000 events per second for 30 minutes, followed by the investigation queries. Record ACK time, ACK-to-visible time, query time for the failed-runs page and for one trace page, bytes read per query, and catalog commits per second. | The numbers are in the repository with the seed, the versions and the machine type. | M |
| 16 · Review | Compare the numbers with the candidate values in framework v0.12: freshness tier F1, the catalog write budget and the P0S window. Write the decision record: the default journal, what failed, and the next stage. | The plan owner approves the decision record. | S |

**Recorded outcome (24 November 2026).** Step 15 verified all 1,800,000 acknowledged events on the segment journal. P95 ingest ACK was 15.0 ms. P95 ACK to committed run was 337.9 s against the 5 s F1 candidate. The step 16 record proposes incremental projection first and awaits @Sergio’s approval. [Stage E decision record](Agent_Trajectory_Stage_E_Review_v0.1.md) · [Benchmark results](benchmarks/stage-e-segment.json)

Candidates for the next stage, to choose in step 16:

- Bounded WAL collection for MemWAL
- External blobs and catalog failover, to finish G1
- A text search index
- Fast/repair ownership for aggregates
- Governance: roles, deletion and holds

## Stage F · Incremental publication and indexed investigation

| Step | Implementation | Acceptance |
| --- | --- | --- |
| 17 · Incremental publication | Resume each partition at the predecessor cut. Append receipts and replace only affected facts, runs, edges and windows. Fence the staged versions and publish one release. | The Stage C crash and correction suite passes. Replay the 30-minute Stage E load on the NVMe, match every acknowledged event, and measure P95 ACK to committed run against 5 s. |
| 18 · Trace and run lookup | Cache pinned query contexts. Build an ordered object-storage directory for trace nodes and individual runs. Resume pages from their last key at the same release. | SQL and indexed reads agree across releases, including late corrections. Compare page bytes with at least ten times as much unrelated history. |
| 19 · Latest failed runs | Maintain a narrow, newest-first index with stable ties. Retire stale entries when status or start time changes. | The public failed-runs query returns the same ordered results as a scan at the pinned release and stops reading once the top 20 are determined. |
| 20 · Qualification | Repeat the seeded local measurements and record hardware, cache state, timings and bytes. Use the framework's separate paired protocol for a SmithDB comparison. | Report local results against Stage E and the 75 ms whole-tree and 65 ms filtered-page median design targets. A comparative win requires equivalent full-tree, single-run, scoped-filter and phrase-search answers, matched durability, and the four P95 bounds in Part V §2. Record unavailable cells explicitly. |

**Local outcome (24 November 2026).** Readback verified all 1,800,000 events after the ingest restart. P95 ACK to committed run was 1.822 s. The repeated parcel trace page took 11.436 ms at P95 and the latest 20 failed runs took 21.790 ms. Reading the same 21 traces at 10.03× history gave a P95 object-byte ratio of 1.00×. [Stage F qualification](Agent_Trajectory_Stage_F_Qualification_v0.1.md) · [Load report](benchmarks/stage-f-segment.json) · [History test](benchmarks/stage-f-scale.json)

Step 16 retains its separate plan-owner sign-off. A paired SmithDB trial remains open. [Competitive measurement protocol](Agent_Trajectory_Framework_v0.12.md#2-definition-of-better-than-langsmith)

## Risks and stop rules

Each risk has a stop rule, so one blocked step cannot hold the whole sequence.

| Risk | Stop rule |
| --- | --- |
| MemWAL does not give a durable position per request, or needs a change inside Lance. | Stop step 12. Record the missing piece as the E7 result. Continue with step 15 on the segment journal only. |
| The pinned Lance version changes MemWAL names or behavior during the MVP. | Do not upgrade inside the MVP. Record the version and move the upgrade to the next stage. |
| The local object store lacks the conditional writes that MemWAL needs. | Try one newer MinIO version. If that fails too, record it as the E7 result and continue on the segment journal only. |
| The projection step grows too large. | Cut scope in this order: order trace edges by time only, then map only the minimum OTLP fields. Never cut the duplicate removal or the atomic publish. |
| A crash test shows a lost acknowledged event. | Stop new work and fix it before any later step. This is exit check E1. |
| The strict sequence blocks on one step. | Only one swap is safe: step 11 can run before step 10. All other steps keep their order. |

## Open points and differences from framework v0.12

This plan changes one rule of framework v0.12: the journal is not selected before the build starts.

- Framework v0.12 says P1 starts only after the P0S journal selection. This plan builds on the fallback journal first and runs the MemWAL trial as Stage D. The shared interface makes that order safe.
- If you accept this, framework Part V §1 needs a short note in its next edition. The framework document is not changed yet.
- Milestone 2 is "G1 core". External blobs and catalog failover are still needed for the full G1.

Open points:

- [x] Who owns the plan and approves the exit checks?
- [x] Is an AWS account with S3 available for Stage D, if MinIO is not enough?

  Decided: MinIO is the object store for all stages. No AWS account is needed.
- [x] Is 1000 events per second for 30 minutes acceptable as the first measured load?

  Decided: the first measured load is 1,000 events per second for 30 minutes.
- [x] Which Lance version is pinned in step 2?

  Decided: pin the latest stable Lance release on the day step 2 starts, and keep it for the whole MVP. On 22 November 2026 that is 14.0.3, released on 15 November 2026. No beta or rc versions.
