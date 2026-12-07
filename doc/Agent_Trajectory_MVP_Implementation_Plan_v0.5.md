# Agent Trajectory MVP Implementation Plan v0.5

Revised 7 December 2026 · Plan owner and exit-check approver @Sergio

**Every engineering blueprint in Stage M must ship, pass a smoke test through its real implementation, and have a scored benchmark before production qualification.** Stage N runs integrated smoke first and benchmarks second. Stage O owns the production capacity result, E15. The v0.9 source describes the physical designs. This edition makes their implementation mandatory for the MVP. Benchmark results inform deployment settings and document trade-offs. [Original engineering blueprints](v0.9_advises.md) · [Framework v0.13](Agent_Trajectory_Framework_v0.13.md)

## Execution order and stage dependencies

**Next implementation sequence.** The candidate advances through these steps in order. Stage and exit-check IDs continue to identify their existing workloads and evidence.

1. **Deliver one investigation through Lance.** Publish a release, list the latest 20 errors, open one trace, compact its tables and resume the pinned cursor. Verify SQL/API agreement and use first-page I/O to decide whether Lance needs an ordered-access extension. [Stage F migration and acceptance](#stage-f--incremental-publication-and-indexed-investigation)
2. **Exercise the three named index designs together.** Run E22 identity filters, E25 JSON/text search and E27 vector grouping through the public services on one pinned Agent Trace and Lance build. Start the I01–I19 qualification record with each trial's executed Lance plan, coverage and comparison to its independent reference. [Stage M implementation and fixtures](#stage-m--engineering-blueprint-implementation)
3. **Complete the declared query coverage.** Map Q01–Q16 to public tests and profiles, build the missing operations for the profiles advertised, and record a disposition for I01–I19. Freeze the resulting candidate. Stage N repeats the integrated smoke suite and scores the benchmarks on those artifacts. A passing Stage N report admits that build to Stage O. [Query coverage before Stage N](#query-coverage-before-stage-n) · [Stage N evidence](#stage-n--integrated-smoke-tests-and-benchmarks)

| Stages | Steps | Dependency and deliverable | Status |
| --- | --- | --- | --- |
| A–C · Fixtures, ingestion and recovery | 1–11 | Independent producer ledger and expected answers, native/OTLP admission, durable receipt identity, sealed reads, crash recovery and corrections. | Implemented baseline |
| D–F · Journal comparison and indexed publication | 12–20 | Keep the segment journal decision. Move the incremental writer and investigation reads to Lance-owned indexes and compaction. | Stage D disposition recorded. Lance-backed reads, incremental publication and physical compaction are implemented. The combined build reconciled 1.8 million events with P95 visibility of 3.366 s. Its 10× trace-page P95 byte ratio was 2.581× against 2×. Its drained failures-page median was 1.742 s against the 65 ms design target. |
| G · Sealed query, storage and journal | 21–26 | A–F supply the reference for scoped JSON search, ordered pages, corrected cached cost, retractable latency, governed FastCDC payloads and segment reconciliation. | Passed E9–E14 locally on v0.4 |
| H–L · Investigation features | 27–31 | H delivers scoped witnesses, I structural grouping, J opt-in process capture, K recorded MCP replay and L the paged Arrow/WASM viewer. These provide fixtures and comparators for M. | Passed E16–E20 locally on v0.4 |
| **M · Engineering blueprint implementation** | **32–40** | Deliver all nine public paths and benchmark drivers. Exercise E22/E25/E27 on the Lance candidate, then complete the declared query coverage. | E22/E25/E27 passed together on `088086e`. Remaining index evidence and hardware-dependent checks are listed below. |
| **N · Integrated smoke tests and benchmarks** | **41–42** | Requires the migrated investigation path, Stage M and the query coverage record. Rerun smoke, then score all nine blueprints and the baseline on the same artifacts. | The migrated smoke run on `6cafce3` left E18/E28 open. Step 42 requires a passing smoke run on the same artifacts. |
| **O · Production performance** | **43–46** | Requires a passing N report. Calibrate the deployment, verify 1 PB retained, then score the 24-hour mixed workload. | E15 pending |

**Stage crosswalk.** A–L keep their letters. Local qualification moves from v0.4 M to v0.5 N. Production moves from v0.4 N to v0.5 O. E1–E20 keep their meanings, including the recorded E7 MemWAL disposition. E21–E29 identify the new blueprint checks. The baseline demo and detailed stages A–L follow below. The historical planning record preserves the v0.4 dependencies, stop rules and advice mappings, including the scope and stage numbers used for its published measurements. [Baseline specifications](#stage-a--prepare) · [Baseline demo and exit checks](#demo-script-and-exit-checks) · [v0.4 planning record](#v04-planning-record)

For local and production qualification on the current candidate, follow [Stage N](#stage-n--integrated-smoke-tests-and-benchmarks) and [Stage O](#stage-o--production-performance-on-the-mvp). The inherited [stop rules](#risks-and-stop-rules) still govern acknowledged data loss and MemWAL eligibility. Step 42 owns their scored local regressions.

**Historical evidence.** On 5 December, candidate `ccba038` reconciled 1.8 million segment-journal events with P95 ACK-to-visibility of 2.207 s. Its Canvas 2D viewer reached 60 FPS on 100,000 spans. These are comparison measurements for the new journal and renderer. The v0.5 reports require fresh measurements on the expanded candidate. [v0.4 integrated report](benchmarks/mvp-local-qualification.json) · [Stage G report](benchmarks/stage-g-qualification.json)

### Remaining work before Stage O

| Stage and steps | Task still open | Evidence or dependency |
| --- | --- | --- |
| E16 | Approve the segment-journal decision record. | Plan-owner review. D12 recorded the MemWAL stop condition, so D13–14 are conditional on a new durable-position contract. |
| F17–20 and G26 | Reduce the 10× trace first-page P95 byte ratio from 2.581× to at most 2×. Improve the filtered-page and under-load whole-tree latencies. Repeat the workload on the final candidate. The ordered first-page 10× byte budget passed on the combined build. Complete the separate SmithDB comparison for any competitive claim. | The combined replay verified 1.8 million events at R1287 with P95 visibility of 3.366 s. Its scoped point-planning budget passed. [Stage F evidence](#stage-f--incremental-publication-and-indexed-investigation) |
| M32–40, query and index coverage | Qualify I02 scoped lookups and I03 ordered access on the combined build. Repeat the I14 trace, thread and user summary checks together on the frozen candidate. Qualify I16 experiment/export membership, frontiers, pins and outbox recovery. | Thirteen public query families have runnable scenarios. Q11, Q14 and Q16 are disabled optional profiles. Twelve index entries, including I04, I15 and I19, passed together on `088086e`. I06 and I12 are disabled and I18 is deferred. [Index dispositions and I15 evidence](benchmarks/lance-payload-bindings-088086e.json) |
| M32, M39–40 | Validate NVMe replica loss across independent failure domains and run TLS capture on all four supported stacks. Repeat the matched GPU run on the final candidate. | The GPU frame target passed separately on the RTX 3060. E21 needs disposable replica devices on independent hosts. E18/E28 need a probe-capable Linux runner. |
| N41–42 | Freeze both revisions and artifact hashes. Repeat the public queries, index trials, journal/restart rehearsal and all nine blueprint smoke checks. Score the baseline and paired workloads on those artifacts and publish the verdict. | The migrated smoke run exercised 13 enabled query families and eight of nine blueprint fixtures. E18/E28 lacked the required Linux capture environment. [Migrated smoke report](https://github.com/imhy/agent-trace/blob/71294c9a1f2aa417f6616d306effc593281560e5/doc/benchmarks/stage-n-smoke-6cafce3/mvp.json) |

### Approved prototype baseline

On 24 November 2026, @Sergio approved the v0.1 goal, scope, parcel demo and exit checks. The prototype used a CLI and Flight SQL, one tenant and project, one static token, two journal partitions, one PostgreSQL instance and local MinIO. Its first fixture used capped inline payloads, a fixed schema, status scans and a five-minute tool-error count recomputed for affected windows. Catalog failover, external payloads and collection were outside that trial. Git revision `7ea4c6e` preserves the baseline through Stage F. [Detailed A–F steps](#stage-a--prepare) · [Demo and E1–E8 criteria](#demo-script-and-exit-checks)

The agreed journal sequence was to build and crash-test the segment path first, then trial the released Lance 14.0.3 MemWAL on the same receipt interface. A missing durable position per request stopped step 12. E7 records that outcome. Fencing and paired performance results for MemWAL remained unmeasured. The approved Stage E load was 1,000 events/s for 30 minutes. Stage F qualified incremental publication on that workload. The Stage E review recorded step 16 as awaiting the plan owner’s separate sign-off. [MemWAL trial](Agent_Trajectory_MemWAL_Trial_v0.1.md) · [Stage E decision record](Agent_Trajectory_Stage_E_Review_v0.1.md) · [Stage F qualification](Agent_Trajectory_Stage_F_Qualification_v0.1.md)

## Demo script and exit checks

Run from a clean checkout and fresh isolated service state. Preserve the original parcel demonstration and exercise the Stage G and H–L paths through their public interfaces.

1. Start the local stack. Send native batch `B42` twice and verify the second request returns its original receipt.
2. Send an OTLP trace and seed the Q03 rank-20 fixture. List the latest 20 errors in its 24-hour window through SQL and HTTP at the same release, then open a trace from the result. Page through parcel trace `tr7` two nodes at a time. Run Lance compaction between pages and verify that the resumed cursor returns the remaining node at the original release. Across both pages, inspect attempts `a1` and `a2`.
3. Send late timeout `e17`. At the old release the trace has zero failed attempts. At the new release it has one. Kill and restart ingest during load and compare readback with the producer ledger.
4. Exercise the journal-position probe on fresh shards. Capture the Stage D stop outcome or the subsequent qualification results if the position requirement passes.
5. Ingest the escaped and wrong-path JSON documents. Use E25 to find a permitted output match after byte 65,536 in the chosen trace, then revoke the field and repeat the read at the same cut. Follow page-size-one results through a collision between two authorized projects. Compare the results with the independent expected answers.
6. Pin a run at cost 10, publish a correction to 6 and read both cuts through a hot and evicted cache. Submit repeated latency corrections across windows and compare both published window populations with a batch rebuild.
7. Admit repeating and low-reuse prompt payloads in both storage modes. Read them back after pack compaction. Erase one subject and verify that a separately held subject can still reconstruct the same prefix.
8. Run the witness query on same-run, split-run and hidden matches. Show failure-group membership for two labeled failures and repeat after reordering siblings.
9. Run a child process under the capture agent and verify its parent span against the instrumented ledger. Replay two tool attempts with identical arguments and different recorded responses.
10. Open the pinned trace in the Arrow/WASM viewer, follow a second page and verify its nodes against the API. Show the E22/E25/E27 Lance evidence and the Q01–Q16 coverage record. In Stage N, run the integrated smoke fixtures for all nine blueprints and the declared query operations, then the scored benchmarks on the same artifacts.
11. For Stage O, show the matching production report. Verify the retained-byte census, 24-hour rate, read latency, recovery and ledger reconciliation against E15.

**Baseline checks**

| Check | Evidence required |
| --- | --- |
| E1 · No lost data | Every acknowledged event appears after each kill test. The ledger match is 100%. |
| E2 · Stable receipts | The same token and bytes return the original receipt. Reusing a token with different bytes conflicts. |
| E3 · Whole releases | Every reader sees a complete release across crashes. |
| E4 · One truth | SQL and `GetTrace` agree at the same release. |
| E5 · Late events | A correction produces a new release, while the original remains readable under its cut. |
| E6 · Aggregate | The five-minute error count matches the independent expected answers at the same cut. |
| E7 · Second journal | Record MemWAL replay positions and the step 12 eligibility decision. If eligible, execute steps 13–14. On a position failure, record those dependent tests as unmeasured. |
| E8 · Numbers | Archive step 15 results for each eligible journal with environment and workload. Record why comparative cells are unmeasured for a stopped backend. |

Stage G defines E9–E14, H–L define E16–E20, and M defines E21–E29. A passing Stage N report identifies the candidate eligible for the Stage O production trial under E15. [Current stage order](#execution-order-and-stage-dependencies)

## One journal interface, two implementations

The segment and replicated quorum backends share the receipt contract below. Stage D records the position check for the original Lance MemWAL candidate. Step 32 specifies the replicated backend.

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
- Sealed reads use the published Lance release. Step 34 adds opt-in live Arrow views over a registered journal cut. Live MemWAL reads retain their separate framework gate.
- Run the same test suite on each journal that passes position qualification.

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
| 8 · Read | A Flight SQL gateway with `AT RELEASE`; without it, the latest release. `GetTrace` with page size and cursor. The "latest 20 failed runs" query from framework Part II §7.2. A small CLI client. | Native and OTLP ingest, failed-runs SQL and the parcel trace lookup run from the CLI. SQL and `GetTrace` agree with the expected answers. | L |

**Milestone 1 · First demo.** The happy path works end to end on the segment journal.

## Stage C · Make it correct

Stage C adds retries, crash safety and one aggregate, and ends with the core of gate G1.

| Step | What to build | Done when | Size |
| --- | --- | --- | --- |
| 9 · Retries and identity | The same token and digest returns the stored receipt. A different digest returns a conflict. Duplicate events fold to one fact. Two different events with the same content stay two. A late event creates a new revision and a new release. | Exit checks E2 and E5 pass. The parcel example shows 0, then 1, failed attempts across the two releases. | M |
| 10 · Crash tests | A test harness that kills a process at a named point and restarts it. Kill points: after the object write, after the catalog commit but before the reply, after projection staging, and after publish. On restart the projection adopts or cancels its saved intent. | Exit checks E1, E3 and E4 pass at every kill point, 20 runs each. | L |
| 11 · One aggregate | A continuous definition for tool errors per 5-minute window per project. On each new release, recompute only the windows touched by new or changed events and publish them with that release. | Exit check E6 passes, also after the late event `e17`. | M |

**Milestone 2 · G1 core on the segment journal.** Exit checks E1 to E6 pass. External blob upload and catalog failover were outside this milestone. Step 25 qualifies managed prompt payloads on the local stack.

## Stage D · MemWAL as the second journal

Stage D tested whether Lance MemWAL could implement the receipt interface. The protocol below preserves the planned comparison and its step 12 stop rule. Steps 13–14 depended on a successful position check.

| Step | What to build | Done when | Size |
| --- | --- | --- | --- |
| 12 · MemWAL journal | `MemWalJournal` implements the four operations. `append` reserves the sequence and token in the catalog, writes through a durable `ShardWriter` put, then registers the range and acknowledges. `read_range` follows `WalTailer` and uses a saved map from batch positions to WAL positions. A buffered write never counts as accepted. Rows are keyed by position, not by run ID. | The step 5 test passes on MemWAL: a batch written by one process is read back in order by another. | L |
| 13 · Same tests, plus fencing | Run the step 9 and step 10 suites with the journal switched to MemWAL. Add the stale-writer test from framework Part IV §1: pause writer A, let writer B take a higher epoch and append, resume A, then try append and flush from A. Add a cleanup dry run: it lists the WAL entries that could be deleted and deletes nothing. Collection stayed disabled for the historical Stage D trial. | E1 to E6 are recorded as pass or fail on MemWAL. The stale writer cannot publish and cannot replace a valid row. The dry-run list is saved with the results. | L |
| 14 · Compare the two journals | Run the same seeded load on each journal, on a clean stack each time. Record ACK time at P50, P95 and P99, object-store requests and bytes per 1,000 events, catalog commits per second, and restart time after a kill. | One comparison table for both journals, with a written recommendation for the default. | M |

**Recorded outcome (24 November 2026).** The step 12 stop rule applied on Lance 14.0.3. E7 records that `ShardWriter::put` returns a writer-local batch range. An independent reader observed different physical locations for the same returned range under different flush groupings. The plan proceeds to step 15 on the segment journal. [Stage D receipt-position trial](Agent_Trajectory_MemWAL_Trial_v0.1.md)

**Milestone 3 · Journal disposition recorded.** Steps 13–14 were unmeasured after the step 12 stop.

Safe, bounded WAL collection remained open at the end of Stage D. Any candidate for journal promotion must also pass the collection and replay checks in step 26.

## Stage E · Measure and decide

Stage E turns the MVP into numbers and one decision record.

| Step | What to do | Done when | Size |
| --- | --- | --- | --- |
| 15 · Measure | Run the demo script as a timed test at a small fixed load. The agreed load is 1,000 events per second for 30 minutes, followed by the investigation queries. Record ACK time, ACK-to-visible time, query time for the failed-runs page and for one trace page, bytes read per query, and catalog commits per second. | The numbers are in the repository with the seed, the versions and the machine type. | M |
| 16 · Review | Compare the numbers with the candidate values in framework v0.12: freshness tier F1, the catalog write budget and the P0S window. Write the decision record: the default journal, what failed, and the next stage. | The plan owner approves the decision record. | S |

**Recorded outcome (24 November 2026).** Step 15 verified all 1,800,000 acknowledged events on the segment journal. P95 ingest ACK was 15.0 ms. P95 ACK to committed run was 337.9 s against the 5 s F1 candidate. The step 16 record proposes incremental projection first and awaits @Sergio’s approval. [Stage E decision record](Agent_Trajectory_Stage_E_Review_v0.1.md) · [Benchmark results](benchmarks/stage-e-segment.json)

Candidates recorded under v0.1 at step 16, before the Stage G scope was set:

- Bounded WAL collection for MemWAL
- External blobs and catalog failover, to finish G1
- A text search index
- Fast/repair ownership for aggregates
- Governance: roles, deletion and holds

## Stage F · Incremental publication and indexed investigation

Start with the segment journal and the six versioned tables. Agent Trace stages logical rows and publishes their exact Lance versions and journal cut in one fenced PostgreSQL transaction. Lance owns index files, fragment coverage and physical rewrites. [Component responsibilities](Agent_Trajectory_Framework_v0.13.md#components-and-responsibilities)

| Step | Implementation | Acceptance |
| --- | --- | --- |
| 17 · Incremental publication | Derive the next range from the predecessor's journal cut and projection schema. Decouple this decision from `index_base` before retiring the application page directory. Append receipts and replace affected rows in staged Lance versions. | Restart the writer across the format transition. Verify that it reads only the new journal range, preserves winning revisions and passes the Stage C crash and correction checks. Match all acknowledged events on the 30-minute Stage E load and measure P95 ACK to committed run against 5 s. |
| 18 · Trace and run lookup | Wire `GetRun`, `GetTrace`, listing and their DataFusion operators to exact scoped lookups and membership scans on pinned Lance datasets. Publish new releases without application-owned `nodes`, `failures` or `ordered` pages or PostgreSQL `release_index_page` descriptors. Keep retained releases and existing cursors readable. Run `--compact` as a Lance fragment rewrite with index remap or rebuild, then publish the resulting versions at the same input cut. | Open a trace, publish a correction, compact with Lance and resume the original cursor. Verify identical scoped nodes and order at the old cut and the correction at the new cut. Protect pinned versions and recovery floors before reclaiming files. |
| 19 · Latest failed runs | Expose tenant scope in the pinned SQL view, including for older project-scoped datasets. Use the complete Q03 tuple in Flight SQL, API, merge and cursor continuation. Start on Lance 14.0.3 with an order-preserving scalar key in a Lance projection. | At R1, ranks 20 and 21 have identical times and run IDs in traces `a` and `b`. SQL and API put `a/tie` on page one. After its R2 correction to success and compaction, the R1 cursor returns `b/tie` once and a fresh R2 page ends with `b/tie`. Exclude the newer hidden error. |
| 20 · Qualification | Repeat the seeded local measurements and record hardware, cache state, timings and bytes. Use the framework's separate paired protocol for a SmithDB comparison. | Report local results against Stage E and the 75 ms whole-tree and 65 ms filtered-page median design targets. A comparative win requires equivalent full-tree, single-run, scoped-filter and phrase-search answers, matched durability, and the four P95 bounds in Part V §2. Record unavailable cells explicitly. |

For a status-filtered page, the writer projects a status prefix followed by the complete order key. Lance builds the B-tree on that column. SQL and HTTP seek the same status, UTC interval and cursor boundary. Old releases use their pinned schema, and the writer can derive the new key from retained run rows. The Q03 fixture compares empty and one-sided windows, missing start times and rank-20 ties with an exhaustive sort. [Ordered access implementation](../crates/trajectory-query/src/gateway/run_search.rs) · [Q03 fixture](../crates/trajectory-conformance/tests/stage_f.py)

Lance candidate `ea8f8b54c` can narrow the status interval using the last fragment of a pinned dataset. The probe applies the complete eligibility predicate, including hidden runs, and examines at most 65,536 physical rows. If it finds K eligible rows, their Kth key gives an inclusive upper bound for the indexed scan over all fragments. An absent bound preserves the original interval. The Flight and HTTP fixtures interleave winners from two fragments, with the newest 24 sample rows hidden, and reopen the continuation on the same release. [Query implementation](../crates/trajectory-query/src/gateway/run_search.rs) · [Ordered-page fixture](../crates/trajectory-conformance/tests/stage_f.py)

**First-page I/O decision.** Compare the Lance plan with an exhaustive sort at the same release for one authorized project, a fixed 24-hour UTC window and 1% matching errors. Check full scoped identities in the correctness pass and time only run ID and start time. Extend the Stage F tests to measure requests, bytes and first-page latency at fixed selectivity with 10× unrelated history. For matched trace pages retain the E14 P95 byte-ratio limit of 2×. For ordered runs, record the pruning bounds and fragments actually read before the twentieth winner. If the scalar-key plan misses the preregistered read budget, use the failing workload to specify a change in the sibling `lance/` repository, pin the tested commit and repeat the comparison. Stage O applies the framework's P95 limit of 5 s under mixed load. [CORE status workload](Agent_Trajectory_Framework_v0.13.md#5-capacity-and-service-level-acceptance) · [Q03 ordering and cursor contract](Agent_Trajectory_Framework_v0.13.md#newest-first-execution-for-run-search)

The local ordered-run benchmark allows up to 2× growth in cold gateway P95 object bytes for the primary cell when total project history grows from 5,101 to 51,010 runs. The authorized 24-hour population stays at 2,100 runs, including 21 errors. Both cuts contain the same newer hidden error. At each cut, compare the indexed query and exhaustive sort over 20 cold/warm pairs per cell. Record direct client latency, metered GETs, HEADs and bytes, and the executed plan with fragment counts. The three diagnostic cells use 0, 1 and 100 errors per 1,000 authorized runs. [Ordered first-page workload and fixture](../crates/trajectory-conformance/tests/stage_f_ordered.py)

**Historical local outcome (24 November 2026, application-owned page indexes).** Readback verified all 1,800,000 events after the ingest restart. P95 ACK to committed run was 1.822 s. The repeated parcel trace page took 11.436 ms at P95 and the latest 20 failed runs took 21.790 ms. Reading the same 21 traces at 10.03× history gave a P95 object-byte ratio of 1.00×. [Stage F qualification](Agent_Trajectory_Stage_F_Qualification_v0.1.md) · [Load report](benchmarks/stage-f-segment.json) · [History test](benchmarks/stage-f-scale.json)

**Lance investigation trial (7 December 2026, `121379b`).** The 30-minute segment-journal run verified 1,800,000 events across 18,000 receipts at R947 after an ingest restart. P95 ACK to committed run was 3.020 s. The repeated trace page took 5.609 s at median and 5.770 s at P95. The latest 20 failures took 7.133 s at median and 7.496 s at P95, with 1,890 object GETs and 30,646,738 bytes per repeated page. For the same 21 traces at 10.08× history, the paired first-page P95 object-byte ratio was 1.417× against the 2× limit. Read latency and index-segment fan-out remain open. The development run shared the workstation with other jobs. Stage N repeats the workload on the frozen candidate. [Build, host, ledger and timings](benchmarks/stage-f-lance-121379b.json) · [Paired trace reads](benchmarks/stage-f-scale-121379b.json)

**Lance B-tree consolidation trial (7 December 2026, `c976961`).** All 1,800,000 events were acknowledged within 30 minutes and verified at R696 after an ingest restart. P95 ACK to committed run was 4.403 s against 5 s. The repeated trace first page took 56.355 ms at median. On 21 matched traces at 10.10× history, the full-tree median was 76.389 ms against 75 ms and the paired first-page P95 byte ratio was 1.965× against 2×. The latest 20 failures took 1,258.665 ms at median against 65 ms, with 1,388 GETs and 30,400,078 bytes per repeated page. During ingestion the concurrent full-tree and filtered-page medians were 366.478 ms and 1,283.389 ms. This development build shared the workstation with other jobs. The filtered-page plan and whole-tree latency still need work. [Host, build and load](benchmarks/stage-f-lance-c976961.json) · [Matched trace reads and concurrent latency](benchmarks/stage-f-scale-c976961.json)

On `2667303`, all eight ordered-page cells matched the exhaustive sort. With 5,101 and 51,010 runs, cold P95 bytes for the 1% error cell rose from 509,779 to 606,307 (1.189× against 2×). The larger cut's connected Flight medians were 397.436 ms cold and 30.825 ms warm. The executed plans show the Lance status-and-order B-tree. These measurements used the fixed 24-hour fixture on a shared development host. The 30-minute ingestion workload measures the absolute Stage F latency targets separately. [Paired plans, timings and physical I/O](benchmarks/stage-f-ordered-2667303.json)

Step 16 retains its separate plan-owner sign-off. A paired SmithDB trial remains open. [Competitive measurement protocol](Agent_Trajectory_Framework_v0.13.md#2-definition-of-better-than-langsmith)

**Status-index load trial (7 December 2026).** Agent Trace `c103ae0` with Lance `c752e722a` reconciled 1,800,000 events and 18,000 receipts after restart at R514. ACK-to-visible P95 was 6.911 s against 5 s. Over 21 matched traces at 10.23× history, first-page P95 bytes grew 1.659× against the 2× limit. After drain, whole-tree median was 38.359 ms against 75 ms. The repeated failed-runs page took 989.876 ms against 65 ms and still made 1,024 GETs for 32,673,044 bytes per request. During publication, whole-tree and failed-runs medians were 436.973 ms and 967.799 ms. Other builds and conformance jobs shared the workstation. Stage F remains open for freshness and filtered reads. [Load](benchmarks/stage-f-lance-c103ae0.json) · [Matched-history and concurrent reads](benchmarks/stage-f-scale-c103ae0.json)

**Concurrent replay publication trial (7 December 2026).** Agent Trace `fe80ce1` and Lance `4757b2a49` reconciled all 18,000 receipts and 1,800,000 events at R586 after the midpoint restart. Durable ACK P95 was 15.324 ms. ACK to visibility P95 was 5.780 s against 5 s. At 10.08× history, the paired first-page byte ratio at P95 was 1.793× against 2×. After drain, the whole-tree median was 29.796 ms. The latest failures took 1,065.422 ms at the median and read 32,983,602 bytes in 1,168 GETs. This cut used the original status interval. During publication, whole-tree and failed-run medians were 456.699 and 1,053.592 ms. Concurrent builds and conformance trials shared the host. The writer subsequently changed to a one-second minimum between poll starts in `9f50a1b`. Its production loop passed the four-second restart fixture and awaits a scored load. [Load and timings](benchmarks/stage-f-lance-fe80ce1.json) · [Matched history and concurrent reads](benchmarks/stage-f-scale-fe80ce1.json)

**Ordered reader on the reconciled R586 release.** The bounded Lance reader in Agent Trace `c3f103b` and Lance `ea8f8b54c` returned the same 20 scoped failures as the producer ledger and the original gateway. On 20 alternating warm requests per build, median end-to-end time fell from 1,083.579 ms to 60.377 ms, within the 65 ms target for this drained cut. Each warm request read 35,368 bytes in 3 GETs, down from 32,983,602 bytes in 1,168 GETs. First-call end-to-end time was 467.360 ms. The writer that produced R586 used the earlier build. Qualification under concurrent publication and the separate 10× ordered-history comparison remain open on the combined candidate. [Paired R586 timings and object reads](benchmarks/stage-f-ordered-r586-c3f103b.json)

The combined writer and ordered reader on `580508d` with Lance `ea8f8b54c` verified 1,800,000 events in 18,000 acknowledged batches at R1287. P95 ACK was 13.056 ms and P95 ACK-to-sealed visibility was 3.366 s. During ingest, the 24 sampled whole-tree and failed-page medians were 471.799 and 96.860 ms. After drain the repeated failed page took 1,741.875 ms and read 49,611,786 bytes in 2,571 GETs. At R174 and R1287, the same 21 trace lookups covered 180,000 and 1,800,000 events. The first-page P95 byte ratio was 2.581×, above the 2× E14 budget. I02 cold P95 planning time and request ratios were 1.103× and 1.875×. Warm P95 planning time grew 1.169×, with zero planning requests in both warm populations. Neither cut listed an object-store prefix. [Frozen artifacts, query samples and receipts](benchmarks/stage-f-580508d.json)

The same binaries compared indexed and exhaustive ordered reads on 5,101 and 51,010 runs. The primary window contained 2,100 authorized runs and 21 errors at both cuts. The indexed cold P95 grew from 576,235 to 901,409 object bytes (1.564×) against the 2× limit. The 0%, 0.1% and 10% error cells also returned the producer’s exact identities at both cuts. These measurements cover newest failed runs. The root and oldest listings still need coverage under I03. [Both cuts, executed plans and all cold/warm samples](benchmarks/stage-f-580508d.json)

## Stage G · MVP implementation and qualification

Steps 21–25 extend service code and exercise it through public HTTP, CLI or Flight operations. Step 26 implements journal evidence collection. Each step adds its corresponding conformance case in `crates/trajectory-conformance/`. Extend the existing fixtures and producer ledger with independently computed expected results. Carry the candidate build through all six checks. Use fresh namespaces or data directories for destructive recovery and erasure fixtures.

### 21 · Decoded JSON search (E9)

Implement path-bound literal search in `trajectory-query` for eligible fields of authorized, visible run revisions. Decode escaped JSON keys and values, resolve the requested path and match within one leaf. Use the fast byte check only for representations where a negative proves absence under the selected literal semantics. Decode every other candidate, including incomplete or truncated index coverage. Expose the operation at a pinned release and provide an exhaustive scan for comparison.

**Pass E9** when the optimized result returns exactly the independently decoded and ordered scoped IDs. For path `output` and literal `error`, include `{"output":"err\u006fr"}` and exclude `{"metadata":"error","output":"ok"}`. Exercise split array leaves, an escaped key, a hit beyond the preview cap, hidden fields and an updated value visible at only one cut. Capture IDs and path-selection counters for both fast and fallback cases.

### 22 · Ordered cross-project pages (E10)

Replace fixed-project assumptions at token mapping, ingest, projection and query with scoped project identities for the multi-project fixture. Scope journal tokens, receipt lookup, partitions and release roots by project, including migration or a compatible default scope for existing rows. The same token can be used independently in each project. Keep the existing single-project path.

Pin one release per authorized project, and version the list cursor separately from the trace cursor. Use `(start_time DESC NULLS LAST, run_id ASC, tenant_id ASC, project_id ASC, source_ns ASC, trace_id ASC)` with bytewise UTF-8 ID ordering. Use that complete tuple in Lance access keys and bounds, the Flight SQL and HTTP sort, cross-project merge and cursor continuation. Bind the cursor to the cut set, ordering version, filter and effective policy. Return the scoped identity needed to distinguish equal external IDs.

**Pass E10** when traversing page size one yields exactly the authorized exhaustive sort, including two authorized projects that reuse the batch token, timestamp, run ID, source namespace and trace ID with different payloads. Verify retries return the appropriate project’s original receipt. Give a third, unauthorized project the same identifiers and assert it contributes no row or cursor state. Repeat after compaction and a new higher-ranked arrival while continuing the old cursor. Check ties within one source and across sources, then revoke one project and reject the old two-project cursor. A token limited to the other project must only see its own rows.

### 23 · Pinned run-cost cache (E11)

Carry a declared-currency, exact decimal cost through native ingest, the winning run projection and the public run read. Add a bounded cache of **run values** in `trajectory-query`. Key entries by scoped run identity, release or proven-equivalent revision, and effective policy. A valid downward revision replaces the preceding contribution at the new release. On miss or eviction, load from the authoritative pinned release. Expose cache hit/miss and eviction observations to the harness.

**Pass E11** when a seeded run returns 10 at R1 and 6 at R2, in the same currency and decimal scale, on cold reads, verified cache hits, forced eviction and gateway restart. Re-read R1 after populating R2. Compare with SQL at both releases and check replay of the correction. After revocation the warm cache must enforce the new permission. Save the pinned results and counters so an always-bypassed cache cannot pass.

### 24 · Retractable latency quantiles (E12)

Extend the writer's window state with versioned duration units, bucket mapping, zero bucket and configured relative error. Retain each winning observation’s prior window and bucket. Within one fenced release, record the stable change ID, subtract its prior contribution and add the replacement, including both legs of a window move. Apply retries once, retain earlier published states and enforce nonnegative bucket counts at publication. Rebuild from pinned winning samples if a prior contribution expired or the mapping changed. Expose sample count and quantiles through Flight SQL.

**Pass E12** when the per-window counts and bucket populations match an independent rebuild exactly at each pinned cut. For the fixture configure relative error `alpha = 0.01`. Compare P50/P95/P99 with sorted, nonnegative nanosecond durations at nearest rank `ceil(q × N)` (one-based). Require absolute error at most `alpha × reference_value`, an exact zero for a zero quantile and null for an empty population.

Include zero, empty and boundary buckets, duplicate and out-of-order corrections, a cross-window move, expired prior contributions, incompatible mappings, a staged one-leg crash and restart. Detect an impossible negative final bucket and require a verified recovery before publication. Feed both implementations identical corrections on the same pinned inputs and host. Record update/rebuild counts, elapsed time and state bytes. Publish the measured trade-off and the default chosen for this workload.

### 25 · Scoped FastCDC payload storage (E13)

Implement compressed whole-object and FastCDC storage behind the managed prompt ingest/read path. Version the chunker parameters and compression settings. Use tenant-keyed identities scoped to the policy and erasure domain. Record an ordered manifest with immutable pack ranges, lengths and per-chunk and whole-payload digests. Verify every dependency before acknowledging, and resolve retries idempotently. Register prompt and tool-definition bodies through the governed payload path and journal a references-only event binding the immutable manifest and its digest. Scope the idempotency token and bind the original request digest. Keep duplicate plaintext out of the journal, evidence tables and logs.

Publish new pack mappings atomically during compaction. Retain reachable generations through active pins, retries and holds. On erasure apply the suppression ledger before reads or restore, invalidate caches and reclaim exclusively erasable material.

**Pass E13** when equal synthetic inputs reconstruct byte-for-byte in both modes on initial read, retry, pinned read across compaction, and restart. Interrupt staging before ACK and require either a recoverable accepted manifest or an unacknowledged retry. Erase one subject while another holds an identical prefix, then restore pre-erasure state with the current suppression ledger. Verify reuse within one permitted domain and distinct physical or independently erasable copies across the erasure boundary. Check the managed inventory, including packs, old generations, journal evidence and restored objects. Read from a pre-erasure pin as well as the current release. The erased payload stays inaccessible and its exclusively erasable data is purged or verifiably cryptographically erased. The held payload still reconstructs.

Benchmark repeated conversation prefixes and a low-reuse control with the same codec, policy, input bytes and hardware. For each corpus and mode report logical input bytes, physical bytes stored (packs, manifests, metadata and retained generations), actual MinIO response-body bytes, GET count, CPU milliseconds per MiB, and P50/P95/P99 ACK and reconstruction latency in milliseconds. Publish `1 − chunked_bytes / whole_object_bytes` on the same corpus and storage boundary. A 75–90% savings claim requires measurements on the named corpus. Enable a deployment default only on its measured trade-offs.

### 26 · Journal evidence (E14)

Extend the conformance runner to collect Stage D's independent replay observations and the Stage F segment benchmark into a dated decision report for the candidate. On 24 November 2026, Lance 14.0.3 returned the same writer-local range for requests at different physical locations under grouped and separate flushes. The selected segment journal subsequently measured 16.824 ms P95 durable ACK and 1.822 s P95 ACK-to-first-committed-run at 1,000 events/s for 30 minutes on one host. These are the historical comparators. [Stage D position trial](Agent_Trajectory_MemWAL_Trial_v0.1.md) · [Stage F measurements](Agent_Trajectory_Stage_F_Qualification_v0.1.md)

**Pass E14** when a fresh independent reader reproduces the request/epoch, returned range and physical entry/offset observations, the evidence supports the recorded journal disposition, and the segment benchmark reconciles every acknowledged event.

Run seed 42 with 100-event batches at 1,000 events/s for 30 minutes and the midpoint ingest restart. Require 18,000 durable batch receipts, all 1,800,000 event identities and evidence digests reconciled, P95 ACK-to-visibility at most 5 s and paired P95 first-page object-byte ratio at most 2× with at least 10× history. Record P50/P95/P99 durable ACK and visibility, absolute sample counts and issued storage requests. Compare current ACK with the historical 16.824 ms P95 using the same timing boundary. Record hardware, cache and build differences beside the comparison. Use the ACK timing breakdown as the baseline for the required E21 quorum comparison. A successful position-probe command can reproduce the negative MemWAL result. A changed result reopens steps 12–14 before any promotion.

**When a required path needs a Lance change.** Preserve the original probe on unmodified 14.0.3. Develop the missing storage capability in the sibling `../lance` checkout from a recorded base commit (the 14.0.3 tag resolves to `c7dc014f1e722ad7dcc9a731991e4f33bb8852bb`). Test the candidate in isolation, pin its exact commit in the Agent Trace manifest and lockfile, and review Arrow/DataFusion versions, feature resolution and retained-data compatibility. Record both revisions in the Stage G report so a clean checkout can reproduce each result.

If a required path needs per-request physical WAL coverage, implement and test the association at the durable put boundary. Compare each returned request/epoch and physical entry/batch range to an independent reader after grouped and separate writes and a writer restart. Before promoting a journal candidate, execute steps 12–14, including stale-owner append/flush and E1–E6 reconciliation. On a disposable namespace qualify bounded collection with retained replay floors, active pins and a resumed stale writer. Verify safe collection makes progress and all protected receipts remain recoverable. During any backend transition, fence the outgoing writer, keep one authoritative registration per logical batch and reconcile retries across the switch. Record candidate results beside the original probe and rerun the full six checks on the selected release. An exploratory journal variant can stay unselected while the segment path satisfies the MVP checks.

### Reproduction and release evidence

Run the existing baseline targets from the Git root.

```sh
make test
make infra-up
make test-stage-b
make test-stage-c
make test-stage-d
make test-stage-f
```

Stage G provides two Make targets. `make test-stage-g` runs the deterministic public-path fixtures on local PostgreSQL and MinIO and belongs in CI. `make bench-stage-g` runs the paired signed-bucket and FastCDC workloads, captures the pinned Stage D probe, and invokes the full Stage F benchmark on a fresh dataset. For scored runs, use the documented Stage E environment and fresh `STAGE_E_DIR` for the Stage F load. [Benchmark setup](../README.md#run-the-stage-e-benchmark) · [Stage F command](../README.md#run-stage-f)

Publish the v0.5 machine-readable verdicts in `doc/benchmarks/stage-g-v0.5-qualification.json` with the UTC run date, code revision and lockfile digest, dependency and codec versions, seeds, environment, commands, release cuts, expected/actual values, counters and digests or paths to retained raw logs. Include one row per E9–E14 plus the baseline results. A failed or missing result keeps MVP exit open. Record benchmark comparisons even when the simpler storage or rebuild strategy wins. A short CI run exercises correctness. The 30-minute benchmark supplies the scored journal evidence.

## Stage H · Scoped witness queries

**Step 27 · E16.** Implement the Q04 query over self, trace root and authorized members of the trace or thread at a pinned cut. A witness is a visible run that satisfies a complete clause. Expose ordered entity IDs and their witness IDs through the public query API. Within one existential clause, apply all predicates to the same run. Resolve separate clauses independently. Evaluate the optimized path against a reference semijoin, including clause counts beyond the optimized representation. [Framework Q04](Agent_Trajectory_Framework_v0.13.md#part-iii--competitive-requirements-and-query-coverage) · [v0.9 Part III §2](v0.9_advises.md)

**Local check.** Seed a trace with a failed tool call and a successful sibling that called service X. The single clause “failed and called X” must miss. Two separate existential clauses must match with the two expected witnesses. Add one run that satisfies both, a matching hidden sibling, and a correction visible only at the next release. Require exact agreement with the independent evaluator on IDs, order and witnesses, including 63, 64 and 65 clauses. Benchmark scanned rows, peak memory and latency on the same inputs.

## Stage I · Structural failure grouping

**Step 28 · E17.** Add a versioned Weisfeiler–Lehman fingerprint over typed, authorized trace edges to the embedding-based candidate search. Expose group IDs, counts and supporting runs at a pinned release through the native investigation API. Keep group assignment deterministic for the declared model, fingerprint version and tie rule. Re-evaluate the visible population after a correction or permission change. [v0.9 Part VI §2](v0.9_advises.md)

**Local check.** Seed two labeled causes with similar error text and different call structures. Include a sibling reordering of the same failure and one inaccessible witness. Check expected memberships and counts, stable IDs on reorder and rebuild, and removal of revoked evidence. Benchmark structural-plus-embedding grouping against embeddings alone on the same held-out labeled corpus. Before scoring, freeze the label set and acceptable false grouping and missed grouping rates. Publish both rates, assignment latency, and time to correct diagnosis for each method.

## Stage J · Opt-in eBPF capture

**Step 29 · E18.** Implement a Linux collector for opted-in agent processes. Observe subprocess start and exit and permitted transport timing, correlate them to the SDK parent span, and send the observations through native or OTLP admission. Preserve the distinction between first transport data and the first token observed by the SDK. Record kernel version, probe support, required privileges and dropped-event counts. [v0.9 Part VI §3](v0.9_advises.md)

**Local check.** Run an instrumented parent with overlapping children, an unrelated process, and a local streaming tool that sends headers before its first token. Compare captured IDs, parents, exits and timing with an independent process and SDK ledger. Require every expected child exactly once and zero unrelated attributions in the deterministic fixture. On the declared Linux runner repeat the workload with capture off and on. Record CPU overhead, losses, misattributions and timing differences against budgets fixed before measurement. A fixture replay can test decoding in CI. E18 requires observations from a live probe.

## Stage K · Deterministic tool replay

**Step 30 · E19.** Implement the MCP replay tool and its recorded-response endpoint. Bind a replay session to the authorized project and trace cut. Resolve each request by call identity, attempt and canonical argument digest, and return the recorded response bytes. Define distinct results for an unmatched call and for a replay whose permission has been revoked. Keep fixture runs isolated from live tool side effects. [v0.9 Part VI §4](v0.9_advises.md)

**Local check.** Record two attempts with identical arguments and different outputs. Replay each after restart and compare its output digest with the producer ledger. Exercise a divergent call, an erased payload and a revoked session at the old cut. Check the expected result in each case and verify the external test tool received zero live calls. Measure cold and warm P50/P95/P99 on loopback. Report the recorded-response lookup time against the source’s sub-millisecond target and the client’s full MCP round trip separately.

## Stage L · Arrow/WASM trace viewer

**Step 31 · E20.** Build a browser trace viewer that consumes paged Arrow record batches from the authorized trace service. Use WASM for decoding and layout, preserve scoped node identities and typed edges, and enforce the release, access checks and page budgets on continuation. Support inspecting a node and filtering the visible trace. [v0.9 Part VI §5](v0.9_advises.md)

**Local check.** In a real browser, open a small trace with retries and a hidden sibling. Traverse page boundaries, inspect a node and filter. Compare visible IDs, edges and selected values with an independent expected tree. Publish a correction during pagination and verify the old cut. Revoke access and verify the next page is denied. Benchmark a seeded 100,000-span trace on declared browser, GPU, viewport and display settings. Report time to first visible page, time to complete layout, peak memory, dropped frames and frame-time percentiles for a repeatable pan/zoom sequence against the 60 FPS target.

## Stage M · Engineering blueprint implementation

Each step delivers a selectable implementation, its public-path integration, independent expected results, and reproducible smoke and benchmark commands. The dependency column names the inputs each step consumes. Steps 35 and 36 feed the indexed query together. After the Stage F investigation path passes, exercise steps 33, 36 and 38 together on one build. Preserve their declared inputs, including the E21 journal replay, E24 residual evaluator and Stage I grouping comparator. Record the Agent Trace and Lance revisions, release cuts, plans and reference results together. Stage M exits when all nine public paths work, their paired benchmark drivers are available, and the candidate meets the [query coverage criteria](#query-coverage-before-stage-n).

| Step and check | Inputs | Required implementation |
| --- | --- | --- |
| 32 · E21 · Replicated NVMe WAL (I §§1–1.2) | B/C journal and fencing, G payload durability and E14 ledger | Implement a selectable three-replica backend with versioned 4 KiB aligned frames, CRC32C and content digests, direct I/O and `io_uring` write/fsync. Fence epochs and recover the exact request, ordinal range, dependencies and physical decision after a lost reply. ACK requires two durable replicas and recoverable receipt registration. Archive and verify ranges before collection. |
| 33 · E22 · Tiered identity deduplication (V §1) | C’s exact scoped identity decision, E21 journal replay | Keep atomic token/digest registration in the receipt authority. For normalized event identities and revisions, use Lance exact lookup with Cuckoo filters over active identities and Ribbon filters over sealed segments. A negative can skip a probe only for a generation with verified coverage. Serialize exact insertion and take the exact path on positives, partial coverage, failed construction or stale generations. Rebuild under replay, rollover and erasure. |
| 34 · E23 · In-flight Arrow hot-span arena (II §1) | G’s scoped run revisions, durable cuts and current policy | Implement the sticky per-shard arena for active span lifecycle updates. Expose zero-copy Arrow views through GetRun, GetTrace and query execution. Pin buffer ownership and generation across concurrent mutation, eviction, sealing and writer takeover. Reconcile live results with the sealed cut. |
| 35 · E24 · SIMD JSON residual scan (II §2) | G’s authorized path/leaf predicate and exhaustive decoder | Implement the vectorized byte-search and structural tape paths using `memchr` and `simd-json` or equivalent SIMD kernels. Preserve escaped keys and values, single-leaf positions, duplicate-key handling and the seven JSON validity states. Use exact decoding whenever a byte-level negative cannot prove absence. |
| 36 · E25 · Binary JSON/lexical sidecar (I §§2–2.4) | G’s immutable releases and E24 residual evaluation | Build and read the 64 KiB-aligned `TRJSIDX1` layout through the Lance dataset index API. Bind its checksummed ranges, FST path/term dictionaries, bounded postings, overflow descriptors, validity maps and within-leaf positions to a table version, fragment coverage and row identities. Keep coalesced reads within the byte grant and make publication recoverable. Lance remaps or rebuilds the index on compaction. The gateway uses Lance candidates and an authorized decoded residual for uncovered data. |
| 37 · E26 · DataFusion physical operators (III §§1–2 and overview) | F/G ordering, H witness semantics, E23–E25 live and indexed readers | Register `VisibleRunScanExec`, `TraceTopKExec` and `ScopedExistsSemiJoinExec` in the planner used by the public queries. Use Lance scans for physical lookup and bounds. Apply receipt-cut and permission masks, resolve winning revisions, prune using conservative bounds over the complete sort key, and return same-run witnesses with a verified path beyond 64 clauses. |
| 38 · E27 · HNSW failure grouping (VI §2) | I’s typed graph fingerprint, versioned embeddings, labels and exact comparator | Reuse the native Lance `IVF_HNSW_SQ` index over failure embeddings. Bind its covered population to the pinned input release, embedding version and current access policy. Combine authorized candidates with Weisfeiler–Lehman structure and producer, instrumentation and model versions. Support the four source labels for tool outage, agent/prompt regression, model degradation and retry loop. Reconcile an unindexed tail and remove revoked evidence at query time. |
| 39 · E28 · SDK-free TLS and subprocess telemetry (VI §3) | J’s opt-in scope, parent correlation and independent process/stream ledger | Extend live Linux eBPF capture with the Rust Aya collector and scoped TLS probes for OpenSSL, BoringSSL, rustls and Go TLS on declared versions. Measure process exec/exit, exit status, peak RSS and descriptor metadata. Emit separate first-transport-data and first-token timestamps. Derive a token observation only from a recognized streaming event. Export timing and correlation metadata for the opted-in workload. |
| 40 · E29 · Zero-copy Arrow/WASM GPU viewer (VI §5) | L’s authorized paged Arrow service and WASM viewer | Deliver compressed Arrow IPC pages, Rust/WASM SIMD layout, columnar buffer views and instanced WebGPU and WebGL2 rendering. Preserve scoped identities, edges, selection, filtering, page limits and revocation. Keep node data columnar through layout and draw. Materialize details on inspection. Account explicitly for decompression, transport copies and the GPU upload. |

Agent Trace `06cee82` and Lance `7316ac242` passed the joint E22/E25/E27 public fixtures on 7 December 2026. The report records the executable hashes, actual plans, fragment coverage and reference outcomes for I01, I10, I11 and I17. The build used a local Cargo source override. The remaining index dispositions and candidate-wide Stage N verdict are open. Run `python3 crates/trajectory-conformance/tests/lance_index_trials.py` on the pinned candidate, or pass `--cargo-config` for a local Lance checkout. [Joint index trial report](benchmarks/lance-index-trials-06cee82.json)

### Smoke fixtures and paired benchmarks

Each row specifies a smoke fixture for step 41 and the corresponding scored workload for step 42. Stage M must supply both. Include a positive execution counter, plan node, backend identity or device trace proving that the named implementation handled the request. Exercise fallback paths separately.

| Check | Smoke test and independent oracle | Scored benchmark |
| --- | --- | --- |
| E21 | Admit a batch with a governed blob, interrupt before and after the ACK, take over, then retry the same token. Compare receipts and bytes with the client ledger. Reject a stale owner, corrupt/truncated frames and an ACK without quorum. | Compare NVMe quorum and segment admission at matched durability, workload and payload size. Measure P50/P95/P99 ACK, visibility, fsyncs, throughput, cost and recovery time. Pause archival, permanently remove the leader and its disk on a disposable deployment, and recover all acknowledged data from the survivors. Verify retained replay floors and collection after archival resumes. Report against the source’s 500 ms P50 and 1,175 ms P99. |
| E22 | Race identical admissions and reuse a token with conflicting bytes. Then admit the same scoped event revision in two batches with different tokens. Require two receipts and one winning fact before and after filter rollover, rebuild and restart. Compare receipt outcomes to the producer ledger and projected facts to an exact fold. | Replay the same new/duplicate/skewed streams against exact-only and Lance-filtered identity lookup over increasing segment counts. Distinguish receipt-token probes from event-identity probes. Report observed false-positive rates, cold exact probes/s, CPU, peak RAM, filter build/rebuild time and ACK tails. Evaluate the source’s 110 cold probes/s estimate at its stated rate and fan-out. Label extrapolated values. |
| E23 | Pin an active run, apply a downward cost revision while another client holds its Arrow view, evict, restart and seal. Check both versions and revocation against the event ledger. Check buffer identity and lifetime across updates. | Compare the existing release cache/materialization with the arena on identical active traces and reader/writer mixes. Time key lookup and a 200-span materialization separately against 200 ns and 85 µs. Record CPU, allocations, copied bytes, resident memory and tail latency. |
| E24 | Differential-test literal, path, leaf and validity results on escaped keys/values, malformed or duplicate keys, split array leaves, truncated previews and denied fields. Include one proven byte rejection and one match requiring decoded fallback. | Run scalar and SIMD paths on identical cold/warm corpora. Report bytes/s/core, rejection and fallback fractions, CPU, allocations and end-to-end tails. Test the 12 GB/s/core and 98% rejection hypotheses on a declared corpus. |
| E25 | Round-trip golden layouts through Lance, exercise 1 MiB posting overflow and same-leaf positions, corrupt/truncate each section and retry after interrupted publication. Use an uncovered fragment containing the only permitted match. Require the indexed-plus-residual result to equal the decoded scan across compaction, old pins and revocation. | Compare existing Lance indexes, the Lance `TRJSIDX1` extension and residual scans at matched answers. Sweep selectivity, term frequency, range gaps and byte grants. Measure physical GETs, charged gap bytes, fraction taking one or two GETs, index size, build/rebuild cost and P95/P99 search latency. |
| E26 | Capture the executed plan and the underlying Lance scans, coverage and I/O. Compare each operator with exhaustive pinned sort/semijoin results across a hot-to-sealed handoff, ties, hidden winners, corrections, old cursors and 63/64/65 clauses. | Compare public queries with operators enabled against exact reference plans on identical data. Scale unrelated history by at least 10× at fixed selectivity. Record opened and pruned strata, physical I/O, scanned rows, peak memory and first-page and witness latency. |
| E27 | Compare retrieved neighbors to exact search and assignments to held-out labels for all four causes. Include two causes with indistinguishable text, a hidden neighbor, a correction and an unindexed-tail match. Recheck old and new cuts, revocation and recall after rebuilding on the same pinned population. | Compare exact vector search and HNSW at increasing corpus sizes with frozen embeddings, search parameters, recall@K floor and grouping-error ceilings. Publish recall, false/missed grouping, time to diagnosis, assignment/search tails, index size and build cost. |
| E28 | Run an opted-in local streaming fixture via each declared TLS stack. Its independent ledger distinguishes headers, heartbeat, fragmented first token and child exit. Include overlapping children and an unrelated process. Verify attribution, absent token observations on unsupported formats and zero captured content in exported records. | Pair capture off/on for each TLS stack, recording probe versions, event rate, CPU, RSS, drops, misattributions and timing error versus the fixture’s first-token ledger. Include an SDK-free client and independently instrumented ground truth. Require zero missing or misattributed events on the deterministic fixture. |
| E29 | Open the viewer in a real browser on each GPU backend. Inspect a retry across a page boundary, filter, correct and revoke the trace. Compare IDs, values, visible edges and layout with an independent expected tree. Record selected backend, draw calls and buffer/copy counts. | Compare Canvas 2D and both instanced backends on the same seeded 100,000-span trace, viewport, display and pan/zoom sequence. Report first page, full layout, frame P50/P95/P99, dropped frames, WASM/JS/GPU memory and bytes copied. Score the 60 FPS target on an identified GPU and browser. |

Carry forward the original production paths and independent oracles for signed window corrections (IV), governed payload erasure and FastCDC (V §2 and VI §1), and recorded MCP replay (VI §4). Include an old pin, a permission change and a restart in cross-feature fixtures. For example, an erased recorded result stays suppressed through journal recovery, cached reads and replay. [Original advice by source section](#original-v09-advice-by-source-number)

**E29 physical GPU trial, 7 December 2026.** Both instanced backends drew the pinned trace on a GeForce RTX 3060 in Chrome 158.0.8127.36. The dedicated X display exercised the physical GPU through ANGLE Vulkan. In the first 100,000-span run, each renderer recorded a pan/zoom frame P95 of 33.4 ms. Browser chrome shortened the two GPU viewports by 56 pixels, leaving the paired comparison open. A subsequent 256-span fixture fixed the viewport at 1280 × 720 and 1× device scale for every arm. Idle frame P95 was 16.7–16.8 ms, and pan/zoom still took 33.4 ms at P95. The 16.8 ms frame target is open. [Adapter, workload and timing evidence](benchmarks/stage-m-gpu-a2fd533.json)

**Matched E29 hardware run, 7 December 2026.** The three renderers loaded all 100,000 spans from the same seeded trace and exercised the same scroll and zoom sequence at 1280 × 720 and 1× scale. Canvas, WebGL2 and WebGPU each recorded a 16.7 ms frame P95 over 180 frames, with zero dropped frames. Full load and layout took 18.06, 19.59 and 19.74 s respectively. This meets the 16.8 ms browser-frame threshold on the RTX 3060 with Chrome 158’s virtual Ozone display. Timing measures browser animation frames. The report identifies the service build and the viewport-corrected harness separately. Stage N repeats the comparison on its frozen candidate. [Matched GPU trial and artifact hashes](benchmarks/stage-m-gpu-ozone-a2fd533.json)

### Query coverage before Stage N

Use the framework fixtures as the expected answers for the public tests below. Before Stage N, implement the CORE reads and all public operations required by the existing MVP checks. E15 remains the Stage O production trial. Record the exact operations enabled within each query family. A full `OBSERVABILITY` claim requires its Q01–Q13 and Q15 scenarios, with external sharing declared separately. Q14 and Q16 have independent profiles. For the wider observability work, start with Q10 to exercise membership, feedback ordering, pinned export and current permissions end to end. [Query acceptance scenarios](Agent_Trajectory_Framework_v0.13.md#query-acceptance-scenarios) · [Q10 expected rows](Agent_Trajectory_Framework_v0.13.md#experiment-comparison-expected-rows)

| Family | Profile or MVP dependency | Public test to deliver |
| --- | --- | --- |
| Q01 · Point and batch lookup | CORE lookup, observability attachments | Get one scoped run, list known IDs, open its project link and fetch the permitted attachment. Meter zero body bytes on metadata reads. |
| Q02 · Trace tree | CORE trace reads, observability membership | Open the root, list its members and resume a pinned child page after compaction. Compare the root and parent links with the fixture. |
| Q03 · Ordered runs | CORE status search, E10 cross-project pages | Run the Stage F rank-20 collision through SQL and HTTP, then run E10 across two authorized projects and a denied project. |
| Q04 · Scoped witnesses | `OBSERVABILITY`, E16/E26 | Execute the same-run conjunction and the two independent clauses. Verify each witness ID and suppress the hidden sibling. |
| Q05 · JSON paths | `OBSERVABILITY`, E25 path coverage | Query path presence and prefix. Distinguish a literal dotted key, a nested path, null and absence. |
| Q06 · Typed values | `OBSERVABILITY`, E9/E24/E25 search | Exercise a typed range, a string equality and a phrase in a single array leaf. Drop coverage of the matching fragment and recover the same answer. |
| Q07 · Text search | `OBSERVABILITY`, E9/E24/E25 search | Run phrase, token, prefix, substring, wildcard and complement queries over allowed fields. Compare full-content matches with the exact decoder. |
| Q08 · Threads | `OBSERVABILITY` | Build ordered turn and message membership. List the thread, follow its turns and compare lifetime statistics with the requested time window. |
| Q09 · Grouped statistics | `OBSERVABILITY`, E6/E12 cover errors and latency | Publish grouped contributions. Read counts, cost, rate and P95, drill into the matching population and replay the pinned read after a correction. |
| Q10 · Experiments | `OBSERVABILITY` | Implement example/experiment/run membership, feedback revisions and comparison export. Match the four specified release/grant results, including the empty cell and revoked example. |
| Q11 · Shared reads | Optional sharing under `OBSERVABILITY` | Read a scoped shared thread, open its message stream, revoke access between pages and verify denial of the next delivery. |
| Q12 · User activity | `OBSERVABILITY` | Aggregate completed roots per user. Page by latest activity and verify counts, tokens and cost as a newer release changes the order. |
| Q13 · Saved views and facets | `OBSERVABILITY` | Validate, save and reopen a filter. Resolve tag counts and drilldown at the pinned release under the reader's current policy. |
| Q14 · AI-assisted search | Optional `AI_SEARCH` | Return the editable structured filter and authorized subagent evidence. Check model/version and measure approximate retrieval separately from exact answers. E27 still requires its vector-index trial. |
| Q15 · Monitoring | `OBSERVABILITY` | Exercise a versioned rule, feedback, review queue and export. Redeliver a trigger and publish a correction. Verify one logical action and the recovery transition. |
| Q16 · MCP investigation | Optional `MCP` investigation | Find a failure, open the witness and export the same pinned ATIF example through native and MCP APIs. Check retry identity and revoke before delivery. E19 retains its separate tool-replay fixture. |

The Q01 fixture reads a scoped run through `get-run`, follows its pinned project link and batches known identities with `get-runs`. A named attachment requires the current `["attachments", name]` grant and an active erasure domain. The body meter counts object ranges under the managed payload prefix. [Q01 public fixture](../crates/trajectory-conformance/tests/query_lookup.py)

Q02 uses the writer's versioned `trace_replay` Lance projection. Parent and retry dependencies determine which nodes are ready, with event time and scoped identity breaking ties. The same traversal orders live Arrow snapshots. Compaction preserves old cursors, and a legacy release can acquire ranks from its pinned runs and edges. The public `trace-members` and `trace-roots` operations take the project, source namespace and trace ID. [Q02 public fixture](../crates/trajectory-conformance/tests/query_tree.py)

The Q03 report records the SQL and HTTP rank-20 identities, the R1 continuation after compaction, and the E10 cross-project pages. Q04 checks trace T with one same-run clause and two independent clauses. The fixture compares the exact and physical evaluation at R1, after adding the R2 witness, after compaction, and after hiding that witness. [Q03 rank boundary](../crates/trajectory-conformance/tests/stage_f.py) · [Q04 witness fixture](../crates/trajectory-conformance/tests/stage_h.py)

Q05–Q07 share the public `filter-documents` operation. Each request supplies a project, a release and a predicate. A path is an array of literal field names and optional zero-based array positions. A field step traverses arrays existentially. The `at`, `path_prefix`, `same_element` and `text` predicates apply current field and run grants. A prefix enumerates authorized descendants present in each result. Numeric comparisons retain up to 76 significant digits and a normalized decimal scale from −76 through +76. Overflow and duplicate keys at the selected path yield unknown for that comparison, including under negation. Null is present and has its own test. Text modes use case-sensitive decoded Unicode and whitespace tokens. Phrase adjacency is local to one string leaf. The wildcard matches the whole leaf, with `*` for any sequence and a backslash to escape the next character. The fixture compares each request to the exact reader on pinned Lance data, including revisions, compaction, revocation and a matching append. Native path and text index qualification is recorded separately under E25. [Q05–Q07 public fixtures](../crates/trajectory-conformance/tests/query_documents.py)

The joint `3a2c9f1` service trial used Lance `c752e722a`. The pinned runs table supplied path-presence and within-leaf substring candidates through its Lance scalar index. Five analyzed public queries used the index and agreed with the exhaustive reader. Four queries read a release with one uncovered fragment. The compacted query reported two indexed segments and zero uncovered fragments. All 32 Q05–Q07 cases passed, including the negative and access-revocation cases. The typed range used path presence and exact numeric verification. I08 typed range acceleration remains open. [Joint E22/E25/E27 and Q05–Q07 evidence](benchmarks/lance-index-trials-3a2c9f1.json)

Lance `4757b2a49` adds typed path postings to layout 3. The Q06 reader seeks null, boolean and exact string postings or an interval of order-preserving decimal keys. It binds indexed and uncovered data to the same pinned dataset and rechecks the authorized decoder. Numeric keys use the original JSON token, with the same 76-digit and normalized scale limits as the decoder. The I08 trial checks values above 2⁵³, an uncovered winning value, closed and open bounds, a compacted release, insufficient index I/O budget and revocation. [Public decoder comparison](../crates/trajectory-conformance/tests/query_documents.py) · [Index qualification driver](../crates/trajectory-conformance/tests/lance_index_trials.py)

Q08 uses explicit project thread membership on winning run rows. Within a thread, a turn is identified by source and turn ID. A producer that supplies a thread without a turn ID uses its trace ID as the turn. Turns may cover multiple traces. `query-threads` and `thread-stats` label lifetime and selected-window statistics. `thread-turns` returns chronological turns and scoped run references. In the reverse direction, `get-run` returns the visible run’s thread and effective turn at the requested release, including when a correction moved the run to a different thread. `thread-messages` follows ordered run message references, and resolves optional string content only under the current grant for its path. Page cursors bind the complete sort key, operation, selection, caller and release. [Q08 public fixture](../crates/trajectory-conformance/tests/query_threads.py)

For thread headers, the writer groups winning contributions by thread, source and effective turn across every participating trace. It rebuilds both affected threads when a member moves. Lance stores and indexes the resulting `thread_turn_summaries` at the release cut. Q08 combines exact turn durations and usage into lifetime and selected-window headers. Q09 also reads whole-turn summaries. Member-level output, restricted run grants and feedback resolve from pinned contributions. The fixture verifies a split-trace turn, an unfinished turn, a membership correction, signed-pinned reads and a missing-table rebuild. [Turn summaries and independent fixtures](../crates/trajectory-conformance/tests/query_threads.py)

Q09 publishes one `run_contributions` row per winning scoped run in the same fenced release. It retains event times, grain identifiers, declared token usage and each run's own charge. The run, trace and turn grains use UTC start time, the half-open request window, and UTC-aligned buckets. Trace and turn duration spans the first visible start to the last end when all members have ended. Costs add each reported member charge once within its currency. Missing usage has a separate coverage count. `group-stats` returns exact nearest-rank percentiles and the error-rate numerator and denominator. `stats-drilldown` returns the contributing scoped identities for the selected bucket and metric. Both enforce current grants and can recompute from retained runs. [Q09 oracle](../crates/trajectory-conformance/tests/query_stats.py)

For trace-grain Q09, the writer publishes one `trace_summaries` row per source trace. Its start is the earliest member start. Its latency spans through the last completion when every member has an end. Currency and token totals carry their sample counts. The query reads the pinned summary for a whole trace, and reads contributions for restricted run grants, member selection, feedback or drilldown. Replies include the grain, dimension, policy, release, window and currency convention. The fixture compares both paths after a correction and after a rebuild from a legacy release. [Trace summary and exact-reference cases](../crates/trajectory-conformance/tests/query_stats.py)

The Q10 fixture admits example membership, experiment repetitions and revisioned feedback through `POST /v1/experiment-batches`. The writer publishes their Lance table in the same release as the runs. `compare-experiments` and `export-experiments` take an ordered list of experiment IDs and a feedback key. If a repetition has multiple visible feedback IDs for that key, select the desired ID. Exports require an explicit release. Both reads apply the current example and run grants. The fixture checks the four design answers, signed cursor continuation, compaction, restart, and export digests. [Q10 public fixture](../crates/trajectory-conformance/tests/query_experiments.py)

I13 uses a versioned Lance table of winning feedback revisions. Each row binds the subject, key, feedback ID, score and typed value to one instance. Numeric scores and numeric feedback values use binary64. String and boolean values have distinct typed columns. The query path checks active example, repetition and run membership under current grants. A tombstone continues to win against a later arrival with a lower revision. `query-feedback` supports subject and revision lookup, score intervals and scalar value equality, with a pinned cursor. The exact reference folds raw observations in revision and receipt order. The Q10 comparison and Q09 feedback statistics read the same winning projection. [I13 public fixture](../crates/trajectory-conformance/tests/query_feedback.py)

Q12's `user-activity` groups visible completed roots by user and applies the half-open UTC window to completion time. Page order uses latest completion descending and user ID ascending. Token and cost totals include coverage counts, and current identity suppression applies to old releases as well as new ones. [Q12 public fixture](../crates/trajectory-conformance/tests/query_activity.py)

For Q12, `completed_root_usage_5m` stores a partial summary per source trace, user and five-minute UTC completion bucket. Each keeps scaled costs by currency, token coverage and individual root durations. The query merges the samples before computing nearest-rank percentiles. A complete project run grant and aligned window can use the summary. A hidden run or partial bucket uses the pinned run contributions, while a suppressed user is filtered on either path. The writer replaces the touched trace’s old buckets when a correction moves a run to another user or window. [Activity materialization and exact-reference cases](../crates/trajectory-conformance/tests/query_activity.py)

Q13 saves immutable project-scoped filter versions with an explicit release. The catalog serializes revisions and retains the release pin. Opening the view, counting or suggesting facet values, and drilling down all reapply current run and path grants. Each visible run contributes once per distinct string value. The drilldown returns a signed link to the same scoped run and release. [Q13 saved-view fixture](../crates/trajectory-conformance/tests/query_views.py)

For Q10 and I16 the writer publishes `experiment_membership` at the same cut as runs and feedback. Lance indexes the dataset, example, experiment, complete scoped repetition subject and observation identity. The winning revision retains its receipt and tombstone. Comparison, export and feedback queries join active examples and repetitions. An exhaustive read folds the pinned observation history, including when an old release predates the membership table. The fixture removes one repetition while preserving its sibling, redelivers an older revision, rebuilds the table and checks export contents after grant revocation. [Membership and pinned export fixture](../crates/trajectory-conformance/tests/query_experiments.py)

Q15 evaluates a versioned run filter at successive committed releases. Each execution pins its Lance membership and evaluator results, and the catalog commits the pin, predecessor and outbox actions together. The panel reports a status-based score, a pending evaluation or a failed evaluation. A deferred completion accepts one winning outcome. The review queue retains each matching run's admission until it leaves the firing population. Consumers can acknowledge or retry an outbox action by its stable key. Opening an export or queue rechecks the caller's current grant. The public fixture exercises concurrent redelivery, one firing, one recovery, evaluator failure, delayed feedback, a worker restart and revoked access. It also restores a PostgreSQL backup into a fresh catalog schema, reopens the retained Lance output, checks the receipt frontier and predecessor, and redelivers the original notification without incrementing its delivery count. [Q15 monitoring fixture](../crates/trajectory-conformance/tests/query_monitor.py)

The candidate disables Q11 external sharing, Q14 AI-assisted search and Q16 MCP investigation. Authorized callers can discover these settings through `capabilities`. E19 exposes its two recorded tool-replay operations through MCP. E27 exercises vector failure grouping independently of Q14. Stage N checks discovery against the available MCP tools and requires an entry for every family from Q01 through Q16. [Profile fixture](../crates/trajectory-conformance/tests/query_profiles.py)

Agent Trace `1ea07de` and Lance `c752e722a` passed all 13 enabled MVP query-family scenarios and the joint E22/E25/E27 trials on one set of service binaries. The three disabled optional families passed the discovery check. The report records the service and fixture hashes, requests and results, plus the outstanding work for the I01–I19 dispositions. Stage N still requires a frozen build and the scored workloads. [Query and index coverage](benchmarks/lance-query-coverage-1ea07de.json)

List each Q01–Q16 family with its profile and status. For each advertised operation, record the public request and runnable conformance test identifier, caller and scope, pinned release, expected and actual rows or error, and the indexed and exact paths exercised where applicable. Record disabled optional capabilities explicitly. A missing required operation or an unverified claim stays open. Stage N reruns every advertised operation against the recorded expected result.

Complete the I01–I19 qualification matrix for the candidate. Record the Lance mechanism and storage tier, predicate and coverage, build/rebuild/remap evidence, exact fallback and execution plan or measurement. Identify selective indexes left disabled, deferred I18 paths and I19 internal maintenance checks. Keep production enablement separate from the required E22/E25/E27 comparisons. [Lance requirements and per-index checks](Agent_Trajectory_Framework_v0.13.md#index-qualification-decisions)

Agent Trace `cf0e475` and Lance `4757b2a49` passed E22, E25 and E27 on the same binaries as the typed document and experiment feedback trials. Q06 exercised eight typed-index cases and a byte-budget fallback. Q10 exercised 18 feedback selections with eight physical B-trees, including corrections, compaction and reconstruction from retained history. Recorded MCP replay returned both attempts byte-for-byte with zero live tool calls. The one-millisecond reference was met by warm server lookup (P95 0.396 ms). Cold server lookup and warm end-to-end MCP took 435.5 ms and 1.408 ms at P95, respectively. These development trials used a local Lance source override. [Candidate, plans and measurements](benchmarks/lance-index-trials-cf0e475.json)

The three named index trials passed together on Agent Trace `c3f103b` and Lance `ea8f8b54c`. The same build passed the sealed I07 typed-scalar trial and checked both directions of thread membership under I04. The report records nine passing index trials, two disabled selective paths, one deferred path, partial I04 coverage and six pending entries. [Index dispositions, query plans and artifact hashes](benchmarks/lance-index-trials-c3f103b.json)

I02 checks exact scoped lookup after a physical rewrite. The public fixture reuses a run ID in two traces and a trace ID in a denied project. It compares point and membership reads at the original and compacted cuts with the full scoped keys, tests an absent namespace, and records Lance’s run and trace B-tree plans. For each matched point at the two history cuts, the trial starts a fresh gateway and immediately repeats the request warm. It reports direct P95 planning time from release lookup to physical-plan creation, then meters storage calls during planning on a separate pass. The report retains GET and HEAD counts, LIST prefixes, distinct objects and response bytes. It compares both P95 values with the proposed 2× point-lookup budgets. [Scoped lookup and rewrite fixture](../crates/trajectory-conformance/tests/query_tree.py)

The I02 history trial compared the same 21 lookups at R72 and R586, from 178,600 to 1,800,000 events (10.08×). Cold P95 planning time rose from 433.849 to 484.050 ms (1.116×) and planning requests from 16 to 24 (1.5×). Warm P95 time grew 1.056× with zero planning requests at either cut. All points matched and the object store saw zero LIST calls. Both budgets passed on gateway `d681906` with published Lance 14.0.3, reading versions produced by `fe80ce1`. Repeat on the frozen integration build for its I02 verdict. [Matched point-lookup samples and physical plans](benchmarks/stage-f-point-d681906.json)

I15 publishes a sparse `payload_bindings` Lance table at the same cut as the winning events. Its B-trees map a scoped run to its payload references, an opaque erasure domain to its dependent events, and a reference to its bindings. An attachment read checks the current named-path grant and key custody before body delivery. A domain administrator may page through visible dependencies with `payload-admin` and `action=dependencies`. Erasure suppresses old pins. A legacy release reads its pinned events and the writer can rebuild the table from those events and the durable manifest registry. The fixture corrects a binding to another domain, rebuilds a missing table, restores ciphertext after erasure and reads the held domain at each pin. [Payload binding and restore fixture](../crates/trajectory-conformance/tests/query_payload_bindings.py)

On `088086e` with Lance `ea8f8b54c`, all 13 dependency cases passed, and the rebuild restored four bindings. The denied reads fetched zero protected bytes after ciphertext restoration. The held domain returned its original 48,128 bytes. E22, E25 and E27 passed on the same binaries. [Scoped bindings, actual plans and pinned artifacts](benchmarks/lance-payload-bindings-088086e.json)

I04 exposes `trace-neighbors` for incoming and outgoing parent, attempt-owner and retry edges within one scoped trace. Attempt IDs are qualified by their owning run. The writer indexes both edge endpoints in Lance. The query checks run grants on both sides of a parent edge before paging. Its signed cursor pins the release, direction, edge kind, endpoint and policy. The fixture covers a late relink, compaction, an unresolved parent, hidden endpoints and attempt ID reuse. [Typed adjacency fixture](../crates/trajectory-conformance/tests/query_adjacency.py)

The native event’s `links` array can assert `link`, `spawn`, `join`, `send_receive`, `continuation` or `corrects`. Each target names its trace, run and optional attempt. Omitted scope and namespace inherit the source values. An OTLP span link uses the destination trace and span IDs and the submitting project. The winning fact stores its outgoing links in `trace_edges` with the receipt position and revision. Lance indexes the complete source and destination keys. For these six kinds, `trace-neighbors` returns the two scoped endpoints, evidence and whether the destination exists at its cut. It applies both grants before pagination. The response and signed cursor carry every participating project’s release. A correction, late destination or compaction can change a fresh read while a pinned page retains its prior result. Earlier edge-table schemas retain their recorded structural edges. [Cross-project and OTLP fixture](../crates/trajectory-conformance/tests/query_links.py)

I04 passed on Agent Trace `d2bd663` and Lance `ea8f8b54c`. The same binaries passed E22/E25/E27 and exercised 23 cross-trace link cases, 15 structural adjacency cases, six witness selections and five reverse thread-membership reads. The report retains the input cuts, expected endpoints, actual endpoints and executed plans. [Joint I04 qualification](benchmarks/lance-index-trials-d2bd663.json)

For I19 the Stage F rank-20 fixture also inspects the three pinned `runs` versions with Lance. It checks that correcting one of two runs named `tie` creates a deletion file, and that physical compaction moves the other run. All six point reads must return the producer’s scoped identity and status. The original failures cursor must still deliver that second run at its original cut. The probe records the physical addresses separately from the public replies. [Pinned Q01/Q03 remap fixture](../crates/trajectory-conformance/tests/stage_f.py) · [Lance address probe](../crates/trajectory-writer/examples/row_mapping_trial.rs)

On `f1bc69c` with Lance `ea8f8b54c`, the correction moved the first tied run and left the second at physical address 1. Compaction moved that second run to address 8,589,934,592. Its pinned R1 cursor still returned `b/tie`. All six scoped point reads across the three releases matched the producer, and all three named Lance trials passed on the same artifacts. [I19 physical and public read evidence](benchmarks/stage-f-row-mapping-f1bc69c.json)

The I05 sealed-fragment trial uses the same 1,026 rows in sorted and shuffled layouts. It deliberately withholds zone-map coverage from the fragment containing the twentieth eligible run and a null start. Both indexed queries agree with an exhaustive scan at the original cut, the uncovered cut, and after a fragment rewrite and index rebuild. The fixture disables file-level statistics to force evaluation where the zone map has no bounds. Stage N records the candidate’s executed plans and fragment coverage. [Fragment pruning trial](../crates/trajectory-writer/examples/pruning_trial.rs)

The I07 trial checks Lance B-trees for string ID equality and membership, UTC timestamp and latency ranges at nanosecond precision, and signed decimal values at scale two. A correction changes a numeric observation to text. The only numeric match then lies in an uncovered fragment. Step 41 compares indexed and exhaustive reads with the expected row IDs before and after the correction, after compaction and rebuild, and when reopening the corrected cut. It records field IDs, types, coverage and executed plans. Lance 14.0.3 passed all 28 comparisons on candidate `5695f36`. [Typed scalar trial](../crates/trajectory-writer/examples/scalar_range_trial.rs) · [Executed plans and row IDs](benchmarks/lance-scalar-i07-5695f36.json)

Agent Trace `fe80ce1` and Lance `4757b2a49` repeated E22, E25 and E27 together with the public typed document, feedback and adjacency trials. All 15 same-trace traversal cases agreed with the edge ledger. Both I05 layouts returned the correct twentieth winner from an uncovered fragment, including when reopening the old cut after compaction. I04 still needs separate thread-membership and cross-trace qualification. [Joint index results and executed plans](benchmarks/lance-index-trials-fe80ce1.json)

## Stage N · Integrated smoke tests and benchmarks

**Entry.** Freeze the candidate after the Stage F migration, the joint E22/E25/E27 checks and the public query coverage review. Record both repository revisions and artifact hashes. If later query work changed the build, repeat the three index checks on the final artifacts.

**Step 41 · Smoke.** Extend `make smoke-mvp` to run the existing four-second, 4,000-event segment test, the Stage D probe, G–L fixtures, and the two-tenant open-loop rehearsal with a writer restart and an independent receipt/byte census. On the same build run every E21–E29 smoke fixture, the migrated investigation workflow and each declared public query scenario. Verify public results and capture the actual Lance plan, coverage and fallback where applicable. Record a verdict per check. A hardware or toolchain limitation leaves that check open. Run it on a suitable pre-production qualification runner before advancing.

In the step 41 rehearsal, partition seeded identities and receipt ledgers across independent open-loop producers. Use overlapping tenant-local IDs and restart a writer under ingress. Verify the timed rate, drain and reconciliation against independent readers. The verifier must reject both a duplicate receipt and an incorrect byte census. Reuse this driver, tenant routing, writer coordination and verifier for the Stage O CORE reads. [Rehearsal fixture](../crates/trajectory-conformance/tests/stage_m_rehearsal.py)

**Step 42 · Benchmarks.** Extend `make bench-mvp-local` to require a matching successful smoke report, run the A–F regressions with the new indexed path, replay the full E14 30-minute/1.8-million-event workload and the G–L comparisons, then score all nine blueprints. Include Stage F first-page I/O at 10× history and the E22/E25/E27 exact-reference comparisons on these artifacts. Pin the seed, corpus, selectivity, cache state, worker count, host topology, baseline, numerical budgets and measurement boundaries before scoring. Report measured results against both required gates and the v0.9 performance estimates. An estimate missed on a named workload is a recorded measurement. A missed required budget, incorrect answer or unexecuted blueprint leaves qualification open.

**Runners and evidence.** Use the workstation for supported fixtures. Use independent NVMe replica hosts and failure domains for the quorum durability trial, probe-capable Linux runners for all four TLS stacks, and a real GPU/browser for renderer scoring. A three-process rehearsal on one disk exercises the protocol only. Keep the candidate revision, lockfiles, build profiles, service and client artifact hashes, seeds, oracle digests, feature flags, commands, host/device versions and raw logs for every run. Compare alternatives on the same inputs and equivalent hardware and durability.

Publish the two phase verdicts, Q01–Q16 coverage, I01–I19 dispositions and the full comparison matrix in `doc/benchmarks/mvp-v0.5-local-qualification.json`. Write the fresh Stage G results to `doc/benchmarks/stage-g-v0.5-qualification.json` and reference its digest. Preserve the published v0.4 reports as the historical comparison. `make smoke-mvp` and `make bench-mvp-local` implement the two phases. `make benchmark-manifest` prints the workload before scoring. Stage N passes when the declared public query tests, all blueprint smoke cases and the scored comparisons pass their required gates on the frozen artifacts. Stage O consumes that report and the matching artifact manifest.

**Integrated workstation smoke, 7 December 2026.** Agent Trace `6cafce3` and Lance `4757b2a49` verified 4,000 load events, 9,600 events in the two-tenant restart rehearsal, all 13 enabled query families and all three disabled-profile declarations. Eight of nine Stage M smoke checks passed, including E22/E25/E27 and both E29 renderers on a GeForce RTX 3060. E18 and E28 could not run the Linux capture image on this workstation. The smoke command exited unsuccessfully and the scored phase remains pending. The candidate used a local Lance source override. [Integrated report](benchmarks/stage-n-smoke-6cafce3/mvp.json) · [Stage G evidence](benchmarks/stage-n-smoke-6cafce3/stage-g-v0.5-qualification.json)

**Historical smoke result, 6 December 2026 (before the Lance migration).** Candidate `34a3d12` passed E16–E29, the four-second segment load (4,000 verified events), and the two-tenant writer-restart rehearsal (9,600 distinct events, zero failed batches). E21 used three replica processes on one SATA SSD. E28 exercised OpenSSL, BoringSSL, rustls and Go TLS, with the first semantic token timed from a complete SSE delta emitted by the opted-in client. E29 exercised both WebGL2 and WebGPU in Chrome 151 using SwiftShader. Each paired benchmark driver also ran with reduced inputs in unscored mode. The full local comparisons, independent NVMe loss trial, physical GPU frame-rate measurement and production capacity result remain pending. [Integrated smoke evidence](benchmarks/mvp-v0.5-local-qualification.json) · [Stage G smoke evidence](benchmarks/stage-g-v0.5-qualification.json)

## Stage O · Production performance on the MVP

**E15 is pending.** Stage O runs last. Match the candidate to its passing integrated local report, then run the production benchmarks on a named deployment. The capacity question is whether that build can sustain 100,000 logical events/s for 24 hours with 1 PB already retained while queries, streaming jobs and maintenance meet their budgets. [Framework capacity contract](Agent_Trajectory_Framework_v0.13.md#5-capacity-and-service-level-acceptance) · [Local entry criteria](#stage-n--integrated-smoke-tests-and-benchmarks)

### 43 · Deploy the qualified candidate and load driver

Invoke the driver, census and verifier rehearsed in Stage N through the planned `make bench-stage-o` target with the named deployment manifest and the digest of the passing local report. Verify generator, network and observer headroom on the selected topology before scoring. Preserve independent producer ledgers across retries and restarts.

Deploy the ingest, journal, catalog, writer, query, payload, grouping, capture, replay and viewer artifacts identified in the passing local report. Freeze the application and Lance commits, lockfile, artifact hashes, feature flags, partition and replica counts, machine and disk classes, network, object store and catalog topology. Keep authentication, durable ACK, release fencing, erasure policy and compaction enabled. If calibration exposes a missing implementation or a correctness defect, return to implementation and repeat N on the revised candidate before repeating O.

### 44 · Calibrate and verify the 1 PB starting state

At 1 TB and 100 TB, ingest representative traffic through the public API. Sweep offered load to find sustainable accepted throughput and the first saturated component. Record per-shard skew, CPU, network and storage rates, catalog contention, publication lag, compaction debt and cost per million accepted events. Use the measurements to size the cluster and load generators, forecast trial duration and cost, and freeze the workload mix, resource budgets, fault schedule, and recovery deadline before the 1 PB trial.

Physically populate the selected deployment with at least **1,000,000,000,000,000 logical bytes** of representative retained data before starting the clock. Count canonical, uncompressed accepted event bytes once and the original lengths of distinct, referenced governed blobs once. Exclude retries, extra versions, indexes, replicas and duplicate blob references. Record event, blob and physical storage totals separately. Verify the seeded layout against the frozen calibration ranges, including fragment sizes, revision depths, index coverage, pins, tombstones, hot tenants and maintenance backlog. Preserve the census, digests and manifests so another reader can verify the starting state. [Framework starting layout](Agent_Trajectory_Framework_v0.13.md#starting-layout-for-the-1-pb-gate)

### 45 · Run the mixed workload for 24 hours

Exercise 100 active tenants with 25% of ingress on the busiest tenant, 64 interactive clients, four background scans and eight continuous jobs. Keep blob admission, corrections, deletes, indexing and compaction active. Include Stage G search, cross-project pages, cached old-cut reads, quantile corrections and prompt reconstruction in the frozen mix. Use independent clients to check pinned results against expected answers. Record per-tenant tails and cold and warm query results.

Drive the same Lance-backed CORE reads qualified in Stage N through the public API, using its ordering, selected index configuration and artifact manifest. Freeze request deadlines and error budgets before the run. Include client timeouts and failed requests in the workload accounting, and report each class’s failure rate beside its latency distribution.

During calibration assign a nonzero share of the frozen workload to each new capability. Include Q04 reads and failure-group updates/lookups, events from opted-in capture hosts, replay hits and misses, and paged Arrow reads from viewer clients. Record the offered rate, completions, errors and resource use for each class. Sample witness IDs, authorized groups, capture attribution, replay digests and displayed node IDs against independent ledgers at the pinned cuts. Record browser frame times on the identified client alongside server-side page latency. Count each eligible admitted event once across all producers.

Exercise the Stage M physical paths under the declared production mix. Record the quorum and archive positions, receipt-token and normalized identity probes, live arena coverage, SIMD and Lance `TRJSIDX1` execution, Lance scan plans and coverage, HNSW recall samples, TLS attribution and GPU backend. For mutually exclusive deployment choices, freeze the selected configuration and reference its paired Stage N results.

| E15 measurement | Pass condition |
| --- | --- |
| Feature coverage | Each required class executes at its frozen workload share within its declared deadline and error budget. Sampled public results agree with the corresponding oracle. |
| Durable throughput | Sustain **at least 100,000 distinct, durably acknowledged logical events/s for 24 continuous hours** with the full read and maintenance workload active. Score each of 24 consecutive one-hour intervals at ≥360 million new events acknowledged in that interval (≥8.64 billion total). Record offered, accepted, retried, rejected, timed-out and outstanding events per minute. Count each fresh, eligible event once and exclude preload and after-window ACKs. |
| Correctness and recovery | After drain, reconcile acknowledged identities, receipt coordinates, dispositions and evidence digests with the independent ledgers. Require zero acknowledged loss or duplicate logical effects. Exercise writer loss and recovery under continuing ingress. Recovery must exceed ingress and drain accumulated debt by the preregistered deadline. |
| Visibility and queries | P95 ACK to committed raw SQL visibility ≤60 s and designated updating metrics ≤10 s. Latest 50 hot traces and the first trace page (up to 100 events or 1 MiB) each take ≤2 s at P95. The first 20 indexed status matches at 1% selectivity take ≤5 s at P95 and match an exhaustive sort at the same cut. Measure the declared freshness tier from a second client. A production F1 claim additionally requires P95 ACK to committed run ≤5 s. |
| Cost of growing history | Across the 100 TB and 1 PB states, hold query selectivity and matching trace size fixed. Require P95 metadata requests and P95 planning time per point lookup to grow by at most 2×, with no full-history listing. Record physical reads and chargeable bytes, temporary space and maintenance debt. Verify the backlog drains within the agreed window. |

After the steady run, score the framework’s proposed **200,000 events/s for 15 minutes** burst separately. Record the highest sustained rate, saturation point, errors and time to catch up under normal ingress. Keep its event totals outside the 24-hour calculation. [Framework workload and thresholds](Agent_Trajectory_Framework_v0.13.md#5-capacity-and-service-level-acceptance)

### 46 · Publish the verdict and close E15

Publish `doc/benchmarks/stage-o-qualification.json` with the build and topology, reproducible commands, signed starting-state comparison, generator and external-reader time series, request/latency distributions, ledger reconciliation, peak and final backlogs, cost, and raw artifact locations with digests. Report the observed result beside each threshold.

- **Passed** requires verified 1 PB at start and every E15 pass condition on one candidate and topology. Publish the capacity claim with that configuration and workload.
- **Failed** applies when the candidate crashes, saturates its declared deployment, loses acknowledged data, returns incorrect results or misses a required threshold, even if the run ends early. Record the first missed condition, measured sustainable rate and limiting resource. Fix or resize, identify the changed configuration, and repeat the scored run. A changed build must pass the integrated smoke suite and local benchmarks again before rescoring E15.
- **Unverified** applies when infrastructure was unavailable, the starting census was invalid, or an external harness failure or missing evidence prevented a verdict. Preserve any observed candidate failure as failed. Publish the largest verified tier and measured rate so far. MVP production-performance sign-off stays open.

E15 establishes capacity on the tested deployment. Monthly availability, a 5 PB operating claim and a paired competitor benchmark retain their own qualification procedures. [Framework production evidence](Agent_Trajectory_Framework_v0.13.md#10-capacity-acceptance-and-build-order)

## v0.4 planning record

The original v0.4 plan is preserved here and in the baseline sections above. Git revision `99773ae` contains the published edition. In this record, Stage M means local qualification (now N) and Stage N means production (now O). The v0.4 results belong to candidate `ccba038`. For the current candidate and its pending gates, use the v0.5 stage table. [Current stage order and status](#execution-order-and-stage-dependencies) · [Current blueprint requirements](#stage-m--engineering-blueprint-implementation)

**Agent Trajectory MVP Implementation Plan v0.4**

5 December 2026 · Plan owner and exit-check approver: @Sergio

Stages A–L in this edition provide the detailed steps and checks inherited by v0.5. The stage letters and qualification status below describe the v0.4 plan as of 5 December 2026. The current plan records the original approval, subsequent stage numbering and latest results. [Approved prototype baseline](#approved-prototype-baseline) · [Current stage order and status](#execution-order-and-stage-dependencies) · [Framework v0.13](Agent_Trajectory_Framework_v0.13.md)

@Sergio approved the v0.1 baseline on 24 November. Stages A–F record its prototype results. This edition adds five required feature stages to the six Stage G checks. E9–E20 are pending. Stage N (steps 33–36) runs the production trial for E15 after local qualification. [Approved baseline v0.1](#approved-prototype-baseline) · [Framework v0.13](Agent_Trajectory_Framework_v0.13.md)

### Execution order

| Order | Work | Evidence required to advance |
| --- | --- | --- |
| 1 | Reproduce the A–F baseline. Implement Stage G, steps 21–26, and its conformance runner. | Baseline regressions, Stage D disposition, and passing small fixtures on the G paths. Stage M runs the scored E14 workload on the complete candidate. |
| 2 | Implement scoped witness queries (H), structural failure grouping (I), eBPF capture (J), deterministic tool replay (K), and the Arrow/WASM trace viewer (L). Run each stage’s small fixture as it lands. | Working public features and independent checks for E16–E20. |
| 3 | In Stage M (step 32), run the integrated smoke suite first, then the local benchmarks on the complete candidate. | One candidate-linked local report covering the baseline, E9–E14 and E16–E20. [Local smoke tests and benchmarks](#stage-m--local-smoke-tests-and-benchmarks) |
| 4 | Run Stage N, steps 33–36, on the production benchmark deployment. | E15 requires a verified 1 PB starting state and a passing 24-hour mixed-load run on the locally qualified candidate. [Production benchmarks](#stage-n--production-performance-on-the-mvp) |

#### Stage dependencies

The current model defines five sealed tables, the writer projects a fixed project ID, and the trace action returns a JSON page. These are the starting interfaces for the work below. [Wire model](../crates/trajectory-model/src/lib.rs) · [Projection](../crates/trajectory-writer/src/projection.rs) · [Trace pages](../crates/trajectory-trace/src/lib.rs) · [Gateway](../crates/trajectory-query/src/gateway.rs)

| Stage | Required input | Dependency this stage must supply |
| --- | --- | --- |
| G · Sealed query, storage and journal | A–F admission, winning revisions, pinned releases, trace indexes and independent ledger | Introduce the searchable JSON field and authorized field selection in step 21. Step 22 supplies effective project scope, policy and release cuts for the multi-project checks in steps 22–25. Recheck search under that policy. Step 25 supplies governed payload references and erasure enforcement. |
| H · Witness queries | G’s scoped visible runs, policy and pinned cuts, plus the existing trace edges | Supply trace-root and thread membership at the same cut, typed predicate evaluation, and an independent membership scan. |
| I · Failure grouping | Authorized winning runs, typed edges and pinned membership from G/H | Supply the versioned embedding model, labeled corpus, embedding-only comparator and structural assignment rule. Reuse H’s visibility rules when returning supporting runs. |
| J · eBPF capture | Native/OTLP admission, a scoped parent-span identity and a supported Linux capture host | Supply process-to-span correlation, event mapping and an instrumented workload with independent ground truth. Capture can be developed independently of H/I. |
| K · Recorded replay | G’s authorized cuts and E13 payload storage, holds and suppression | Supply durable call/attempt identities, canonical argument digests, recorded result references and MCP session lookup. Native tool fixtures supply these inputs independently of eBPF capture. |
| L · Arrow/WASM viewer | F’s bounded trace pagination and G’s scope and revocation rules | Supply a browser-accessible paged Arrow IPC response, a WASM build and a real-browser fixture. Reuse the same page ordering and access checks as the trace service. |
| M · Local qualification | Working G–L paths, baseline harness, real Linux capture and browser runners | Build and rehearse the load driver, complete the integrated smoke suite, then score the local benchmarks. Publish the exact candidate and evidence for each exit check. |
| N · Production benchmarks | Passing M report, matching artifacts, a sized deployment and independent load generators/readers | Calibrate at 1 TB and 100 TB, verify the physical starting census, run the 24-hour trial, and publish the E15 verdict. |

### Stage G proposals from the v0.9 review

All six proposals are pending. Proposal numbers 1–6 below follow the order of the review. The source column uses the companion’s own part and section numbers. Each linked step specifies the implementation, test inputs, independent expected result and evidence to retain. [Original v0.9 advice](v0.9_advises.md) · [Map of every v0.9 source item](#original-v09-advice-by-source-number) · [Earlier framework decision numbers 1–18](#earlier-numbered-framework-decisions)

| Proposal and source | What the MVP must implement | What proves it works |
| --- | --- | --- |
| **1. Exact JSON search** · II §2, I §2.4 | Search decoded values at an authorized path and within a single leaf. Use the byte prefilter only when it can safely rule out a match. | At `output`, `{"output":"err\u006fr"}` matches `error`. A match only in `metadata` is excluded. Optimized results must equal the independent decoded scan. [Step 21 · E9](#21--decoded-json-search-e9) |
| **2. Newest-first pagination** · III §1 | Order on a globally unique scoped run key and use the same key for pruning, merging and cursor continuation. | Page one row at a time across two projects that reuse IDs and timestamps. Both authorized rows appear exactly once in exhaustive-sort order. A denied project contributes no rows. [Step 22 · E10](#22--ordered-cross-project-pages-e10) |
| **3. Corrected cached reads** · II §1 | Cache run values by release and policy. Apply a winning revision even when it lowers a value. | Correct cost from 10 to 6. The old and new pinned releases return 10 and 6 respectively on cache hits, after eviction and after restart. Compare with SQL. [Step 23 · E11](#23--pinned-run-cost-cache-e11) |
| **4. Retractable latency quantiles** · IV §§1–2 | Retain each prior bucket, subtract the old contribution and add its replacement atomically. Rebuild on missing or incompatible state. | After retries, window moves and restart, counts match the independent rebuild exactly. P50/P95/P99 meet the 1% fixture tolerance. Time the two update paths. [Step 24 · E12](#24--retractable-latency-quantiles-e12) |
| **5. Prompt storage with FastCDC** · VI §1, V §2 | Implement chunked and compressed whole-payload storage with scoped erasure, pinned reads and compaction. | Both modes reconstruct the producer bytes. Erase one subject and preserve a held subject’s identical prefix. Measure storage, reads, CPU and latency on repetitive and low-reuse inputs. [Step 25 · E13](#25--scoped-fastcdc-payload-storage-e13) |
| **6. Journal evidence and selection** · I §1, especially §1.2 | Reproduce the pinned MemWAL position probe and the selected segment journal’s timed run. Record the basis for selecting a backend. | Compare physical locations from an independent reader across grouped puts and writer restart. Reconcile all 1.8 million events on the local segment run and verify the 5 s P95 visibility bound. [Step 26 · E14](#26--journal-evidence-e14) |

Stages H–L cover the five additional proposals from the same review. Stage N scores production performance after all eleven feature and journal checks pass locally.

### Goal and decisions

Prove that a client can ingest, retry and read the correct results after crashes and corrections. Use the same pinned traces to find qualifying runs, group failures, correlate captured subprocesses, replay recorded tool responses and inspect an Arrow trace in a browser. Qualify these paths locally before measuring production throughput, query latency and recovery with 1 PB retained.

| Decision | Choice |
| --- | --- |
| Journal | Build on the object-plus-catalog segment journal. Preserve the unmodified Lance 14.0.3 Stage D comparison. A required MVP capability may include a tested Lance source change pinned by commit. |
| Interface and infrastructure | Exercise HTTP, Flight SQL, CLI, Linux capture, MCP replay and browser reads. Use PostgreSQL and MinIO locally. Declare the capture host, browser client and production topology in the benchmark manifests. |
| Build order | Baseline steps 1–20, Stage G steps 21–26, feature steps 27–31 in Stages H–L, Stage M step 32 for local qualification, then production steps 33–36 in Stage N. |
| MVP exit | Retain E1–E8 evidence and the Stage D disposition. Require passing E9–E14 and E16–E20 local evidence and a passing E15 production report on the same candidate. |

### Scope

Stages A–F established native/OTLP ingest, durable receipts, sealed releases and ledger-based crash tests. Stages G and H–L extend this system. Stage N exercises the complete candidate under production load.

| Surface | Required in this MVP |
| --- | --- |
| Tenancy and pagination | The Stage G fixture uses one tenant, two authorized projects and one denied project with independently pinned cuts. Stage N distributes traffic across the production tenant mix. Preserve existing single-project reads and trace cursors. |
| Queries and corrections | Decode authorized JSON path/leaf values for exact literal search. Expose exact decimal run cost at a pinned cut through cached and authoritative reads. Keep previously published cuts readable under current policy. |
| Window state | Keep the five-minute tool-error count. Add per-window latency quantiles using signed bucket updates and a pinned rebuild path when the previous contribution or compatible mapping is unavailable. |
| Payloads and retention | Keep inline small values. Admit external prompt payloads using compressed whole objects and FastCDC chunk packs. Implement scoped erasure, a hold fixture and safe chunk reclamation for that managed payload path. |
| Investigation and capture | Expose scoped witness results and structural failure groups for authorized runs. Ingest opt-in Linux subprocess and timing observations through the trace pipeline. |
| Replay and visualization | Serve recorded tool responses for a pinned call and attempt through MCP. Render authorized, paginated Arrow trace data in a WASM browser viewer. |
| Deployment | Run local regressions on PostgreSQL and MinIO. Deploy the same qualified build on a sized cluster for the 1 TB, 100 TB and 1 PB trials. Record its durability and failure domains. |

The capacity trial uses sealed reads, including those issued by the viewer and replay clients. The browser deliverable is the trace viewer. Full catalog failover, broad governance, live MemWAL reads, replicated NVMe and the paired SmithDB comparison retain their existing scopes.

The demo, journal contract and detailed steps 1–31 appear above in implementation order. The following entries preserve wording specific to the earlier edition where v0.5 changed a handoff, journal requirement or output path. [Demo and exit checks](#demo-script-and-exit-checks) · [Journal contract](#one-journal-interface-two-implementations) · [Stages A–L](#stage-a--prepare)

**Demo steps 10–11 in v0.4**

> 10. Open the pinned trace in the Arrow/WASM viewer, follow a second page and verify its nodes against the API. Run the integrated smoke fixtures followed by the timed local benchmarks. Show the candidate hashes and each local verdict.
> 11. Show the matching Stage N report for the production deployment. Verify the retained-byte census, 24-hour rate and read latency, recovery and ledger reconciliation against E15.

**Demo exit and handoff in v0.4**

> Stage G defines E9–E14. Stages H–L define E16–E20. The integrated local report identifies the candidate eligible for Stage N and E15. [Execution order](#execution-order)

**Journal contract in v0.4**

> The segment journal implements the Rust interface below. Any MemWAL implementation must satisfy the same contract. Stage D records the result on the pinned version.

**Journal reads in v0.4**

> - Queries read sealed Lance releases in both. Live MemWAL reads stay out of the MVP.

**Stage D comparison in v0.4**

> Stage D adds Lance MemWAL behind the same interface and compares it with the segment journal on the same tests and the same load. This is the journal trial that framework v0.12 calls P0S.

**Step 26 journal comparison in v0.4**

> Run seed 42 with 100-event batches at 1,000 events/s for 30 minutes and the midpoint ingest restart. Require 18,000 durable batch receipts, all 1,800,000 event identities and evidence digests reconciled, P95 ACK-to-visibility at most 5 s and paired P95 first-page object-byte ratio at most 2× with at least 10× history. Record P50/P95/P99 durable ACK and visibility, absolute sample counts and issued storage requests. Compare current ACK with the historical 16.824 ms P95 using the same timing boundary. Record hardware, cache and build differences beside the comparison. Attribute the ACK path before considering a replicated NVMe trial. A successful position-probe command can reproduce the negative MemWAL result. A changed result reopens steps 12–14 before any promotion.

**Stage G targets in v0.4**

> Implement two new Make targets with Stage G. `make test-stage-g` runs the deterministic public-path fixtures on local PostgreSQL and MinIO and belongs in CI. `make bench-stage-g` runs the paired signed-bucket and FastCDC workloads, captures the pinned Stage D probe, and invokes the full Stage F benchmark on a fresh dataset. For scored runs, use the documented Stage E environment and fresh `STAGE_E_DIR` for the Stage F load. [Benchmark setup](../README.md#run-the-stage-e-benchmark) · [Stage F command](../README.md#run-stage-f)

**Stage G report location in v0.4**

> Publish the machine-readable verdicts in `doc/benchmarks/stage-g-qualification.json` with the UTC run date, code revision and lockfile digest, dependency and codec versions, seeds, environment, commands, release cuts, expected/actual values, counters and digests or paths to retained raw logs. Include one row per E9–E14 plus the baseline results. A failed or missing result keeps MVP exit open. Record benchmark comparisons even when the simpler storage or rebuild strategy wins. A short CI run exercises correctness. The 30-minute benchmark supplies the scored journal evidence.

### Stage M · Local smoke tests and benchmarks

**Step 32.** Run these checks in order on the complete candidate. The following aggregate Make targets are implementation deliverables. The existing Stage B–F commands are listed above.

Build the distributed open-loop producer, byte census, independent readers and verifier needed by Stage N. Partition seeded identities and receipt ledgers across producers. Rehearse locally with two producers, overlapping tenant-local IDs and a writer restart. Verify rate accounting on a small timed window, reject a duplicate receipt and an invalid census in verifier fixtures, and demonstrate drain and reconciliation. Implement and exercise the Stage N CORE reads, tenant routing and writer coordination here. Keep this rehearsal in the smoke target.

Local prerequisites include the locked Rust workspace, PostgreSQL, MinIO and a host `psql` for the isolated benchmark database. The default development database also supports the Compose `psql` fallback. The capture runner needs working kernel probes and attach permissions. The viewer runner needs a WASM toolchain for the selected target and a browser capable of the selected renderer. Record a successful live capture and render in the smoke report. [Stack and benchmark setup](../README.md#run-the-stage-e-benchmark) · [Database client selection](../crates/trajectory-conformance/tests/stage_b.py)

| Phase | Planned command | Work and evidence |
| --- | --- | --- |
| Smoke | `make smoke-mvp` | On fresh PostgreSQL and MinIO state, run the four-second Stage E load at 1,000 events/s, reconcile its 4,000 events, then exercise the small public fixtures for E9–E14 and E16–E20. For the journal use the position probe and a short restart rehearsal. Use the actual collector and browser on capable local or CI hosts. Record elapsed time, fixture size and oracle results for each operation. |
| Local benchmarks | `make bench-mvp-local` | After smoke passes, run the baseline regressions, the full `bench-stage-g` protocol (including the 30-minute E14 run), and the paired or scaled workloads in H–L. Record matched inputs, latency distributions, errors and resource usage. Fix each stage’s numeric budgets and measurement boundaries in the run manifest before scoring. |
| Production handoff | Local report | Publish `doc/benchmarks/mvp-local-qualification.json` with smoke and benchmark verdicts, a reference to the Stage G report, and one result per E16–E20. Include the commit, lockfile, service/collector/WASM artifact hashes, seeds, oracle digests, host/browser versions and raw evidence paths. |

Use the same candidate artifacts across the local runs and Stage N. A missing live capture or browser result leaves its check unverified until it runs on a supported host. A correctness mismatch or missed required budget fails its check. Advance to production calibration only after the local report passes. The local targets finish after writing local evidence. Stage N has its own explicit invocation and deployment manifest.

**Local outcome (5 December 2026).** Candidate `ccba038` passed integrated smoke and local qualification on the Intel Core i5-10210U workstation. The 30-minute segment run verified 18,000 receipts and all 1,800,000 events at R1103. P95 durable ACK was 38.646 ms and P95 ACK to a committed run was 2.207 s. At 10.04× history the paired first-page P95 object-byte ratio was 1.00×. All five investigation stages passed their local checks. The Chrome viewer completed the 100,000-span layout in 8.33 s and sustained 60.0 FPS during the measured navigation sequence. The reports include the artifact hashes, oracle results, host details and raw evidence locations. [Integrated local qualification](benchmarks/mvp-local-qualification.json) · [Stage G qualification](benchmarks/stage-g-qualification.json)

### Stage N · Production performance on the MVP

**E15 is pending.** Stage N runs last. Match the candidate to its passing integrated local report, then run the production benchmarks on a named deployment. The capacity question is whether that build can sustain 100,000 logical events/s for 24 hours with 1 PB already retained while queries, streaming jobs and maintenance meet their budgets. [Framework capacity contract](Agent_Trajectory_Framework_v0.13.md#5-capacity-and-service-level-acceptance) · [Local entry criteria](#stage-m--local-smoke-tests-and-benchmarks)

#### 33 · Deploy the qualified candidate and load driver

Invoke the driver, census and verifier rehearsed in Stage M through the planned `make bench-stage-n` target with the named deployment manifest and the digest of the passing local report. Verify generator, network and observer headroom on the selected topology before scoring. Preserve independent producer ledgers across retries and restarts.

Deploy the ingest, journal, catalog, writer, query, payload, grouping, capture, replay and viewer artifacts identified in the passing local report. Freeze the application and Lance commits, lockfile, artifact hashes, feature flags, partition and replica counts, machine and disk classes, network, object store and catalog topology. Keep authentication, durable ACK, release fencing, erasure policy and compaction enabled. If a fixed-project assumption or single writer limits scale, implement the required partitioning or coordination and repeat local qualification on the revised candidate.

#### 34 · Calibrate and verify the 1 PB starting state

At 1 TB and 100 TB, ingest representative traffic through the public API. Sweep offered load to find sustainable accepted throughput and the first saturated component. Record per-shard skew, CPU, network and storage rates, catalog contention, publication lag, compaction debt and cost per million accepted events. Use the measurements to size the cluster and load generators, forecast trial duration and cost, and freeze the workload mix, resource budgets, fault schedule, and recovery deadline before the 1 PB trial.

Physically populate the selected deployment with at least **1,000,000,000,000,000 logical bytes** of representative retained data before starting the clock. Count canonical, uncompressed accepted event bytes once and the original lengths of distinct, referenced governed blobs once. Exclude retries, extra versions, indexes, replicas and duplicate blob references. Record event, blob and physical storage totals separately. Verify the seeded layout against the frozen calibration ranges, including fragment sizes, revision depths, index coverage, pins, tombstones, hot tenants and maintenance backlog. Preserve the census, digests and manifests so another reader can verify the starting state. [Framework starting layout](Agent_Trajectory_Framework_v0.13.md#starting-layout-for-the-1-pb-gate)

#### 35 · Run the mixed workload for 24 hours

Exercise 100 active tenants with 25% of ingress on the busiest tenant, 64 interactive clients, four background scans and eight continuous jobs. Keep blob admission, corrections, deletes, indexing and compaction active. Include Stage G search, cross-project pages, cached old-cut reads, quantile corrections and prompt reconstruction in the frozen mix. Use independent clients to check pinned results against expected answers. Record per-tenant tails and cold and warm query results.

Drive the CORE read fixtures qualified in Stage M through the public API. Freeze request deadlines and error budgets before the run. Include client timeouts and failed requests in the workload accounting, and report each class’s failure rate beside its latency distribution.

During calibration assign a nonzero share of the frozen workload to each new capability. Include Q04 reads and failure-group updates/lookups, events from opted-in capture hosts, replay hits and misses, and paged Arrow reads from viewer clients. Record the offered rate, completions, errors and resource use for each class. Sample witness IDs, authorized groups, capture attribution, replay digests and displayed node IDs against independent ledgers at the pinned cuts. Record browser frame times on the identified client alongside server-side page latency. Count each eligible admitted event once across all producers.

| E15 measurement | Pass condition |
| --- | --- |
| Feature coverage | Each required class executes at its frozen workload share within its declared deadline and error budget. Sampled public results agree with the corresponding oracle. |
| Durable throughput | Sustain **at least 100,000 distinct, durably acknowledged logical events/s for 24 continuous hours** with the full read and maintenance workload active. Score each of 24 consecutive one-hour intervals at ≥360 million new events acknowledged in that interval (≥8.64 billion total). Record offered, accepted, retried, rejected, timed-out and outstanding events per minute. Count each fresh, eligible event once and exclude preload and after-window ACKs. |
| Correctness and recovery | After drain, reconcile acknowledged identities, receipt coordinates, dispositions and evidence digests with the independent ledgers. Require zero acknowledged loss or duplicate logical effects. Exercise writer loss and recovery under continuing ingress. Recovery must exceed ingress and drain accumulated debt by the preregistered deadline. |
| Visibility and queries | P95 ACK to committed raw SQL visibility ≤60 s and designated updating metrics ≤10 s. Latest 50 hot traces and the first trace page (up to 100 events or 1 MiB) each take ≤2 s at P95. The first 20 indexed status matches at 1% selectivity take ≤5 s at P95 and match an exhaustive sort at the same cut. Measure the declared freshness tier from a second client. A production F1 claim additionally requires P95 ACK to committed run ≤5 s. |
| Cost of growing history | Across the 100 TB and 1 PB states, hold query selectivity and matching trace size fixed. Require P95 metadata requests and P95 planning time per point lookup to grow by at most 2×, with no full-history listing. Record physical reads and chargeable bytes, temporary space and maintenance debt. Verify the backlog drains within the agreed window. |

After the steady run, score the framework’s proposed **200,000 events/s for 15 minutes** burst separately. Record the highest sustained rate, saturation point, errors and time to catch up under normal ingress. Keep its event totals outside the 24-hour calculation. [Framework workload and thresholds](Agent_Trajectory_Framework_v0.13.md#5-capacity-and-service-level-acceptance)

#### 36 · Publish the verdict and close E15

Publish `doc/benchmarks/stage-n-qualification.json` with the build and topology, reproducible commands, signed starting-state comparison, generator and external-reader time series, request/latency distributions, ledger reconciliation, peak and final backlogs, cost, and raw artifact locations with digests. Report the observed result beside each threshold.

- **Passed** requires verified 1 PB at start and every E15 pass condition on one candidate and topology. Publish the capacity claim with that configuration and workload.
- **Failed** applies when the candidate crashes, saturates its declared deployment, loses acknowledged data, returns incorrect results or misses a required threshold, even if the run ends early. Record the first missed condition, measured sustainable rate and limiting resource. Fix or resize, identify the changed configuration, and repeat the scored run. A changed build must pass the integrated smoke suite and local benchmarks again before rescoring E15.
- **Unverified** applies when infrastructure was unavailable, the starting census was invalid, or an external harness failure or missing evidence prevented a verdict. Preserve any observed candidate failure as failed. Publish the largest verified tier and measured rate so far. MVP production-performance sign-off stays open.

E15 establishes capacity on the tested deployment. Monthly availability, a 5 PB operating claim and a paired competitor benchmark retain their own qualification procedures. [Framework production evidence](Agent_Trajectory_Framework_v0.13.md#10-capacity-acceptance-and-build-order)

### Risks and stop rules

Stage D has a bounded eligibility trial. The local and production checks stay open until measured on the release candidate.

| Risk | Stop rule |
| --- | --- |
| A backend cannot prove a durable position per request. | Record the observed E7 result and preserve the segment baseline. If a required path depends on that missing capability, implement and qualify a pinned Lance candidate under step 26. |
| A Lance change alters an API or retained data. | Keep comparable baseline and candidate builds, test dependency and on-disk compatibility, and qualify the candidate on clean and populated state before selection. |
| The local object store lacks the conditional writes that MemWAL needs. | Try one newer MinIO version. If that fails too, record it as the E7 result and continue on the segment journal only. |
| The projection step grows too large. | Cut scope in this order: order trace edges by time only, then map only the minimum OTLP fields. Never cut the duplicate removal or the atomic publish. |
| A crash test shows a lost acknowledged event. | Stop new work and fix it before any later step. This is exit check E1. |
| The strict sequence blocks on one step. | Only one swap is safe: step 11 can run before step 10. Preserve the remaining baseline sequence. Stage M scores E9–E14 on the complete candidate, including the full 30-minute E14 run. |

### Framework alignment and prior decisions

The prototype built the segment journal before the isolated MemWAL trial. Stage G qualifies the six previously selected proposals. Stages H–L make the five additional investigation, capture, replay and viewer capabilities mandatory for this MVP. Stage N qualifies the complete candidate at production scale after local smoke tests and benchmarks pass. Full production availability, disaster recovery, the 5 PB expansion and competitive qualification follow the framework’s separate gates. [Framework delivery baseline](Agent_Trajectory_Framework_v0.13.md#delivery-baseline-relative-to-p0s-exit)

**Decisions recorded for v0.1**

- [x] Who owns the plan and approves the exit checks?
- [x] Is an AWS account with S3 available for Stage D, if MinIO is not enough?

  Decided: MinIO is the object store for all stages. No AWS account is needed.
- [x] Is 1000 events per second for 30 minutes acceptable as the first measured load?

  Decided: the first measured load is 1,000 events per second for 30 minutes.
- [x] Which Lance version is pinned in step 2?

  The Stage A baseline pinned published Lance 14.0.3. Stage G preserves that build for comparison and records an exact candidate commit when a required capability needs a Lance change.

### Original v0.9 advice by source number

The table below records v0.4 dispositions. In v0.5 the quorum WAL (E21), Cuckoo/Ribbon filters (E22), live Arrow arena (E23), SIMD scan (E24), binary sidecar (E25), physical query operators (E26), HNSW grouping (E27), Aya/TLS capture (E28), and GPU renderer (E29) are all required in Stage M. [Implementation and acceptance](#stage-m--engineering-blueprint-implementation) · [Paired workloads](#smoke-fixtures-and-paired-benchmarks)

The companion restarts numbering in each part. The rows follow its original order and cover the two parent sections in Part I as well as their numbered subsections. Steps 21–26 and 27–31 identify the required MVP work. Rows marked conditional identify optimizations that need a separate trial if selected. [Original v0.9 companion](v0.9_advises.md) · [Six mandatory proposals](#stage-g-proposals-from-the-v09-review)

| Original section | Implementation and scope | Validation and evidence |
|---|---|---|
| I §1 · Quorum journal | **Step 26, E14** qualifies the segment journal and probes MemWAL. Trial replicated NVMe if tuned journal persistence causes an ACK miss. | Reconcile receipts across restart. For the NVMe trial compare P50/P95/P99 ACK and cost at equal durability, including the source’s 500 ms P50 and 1,175 ms P99 targets. |
| I §1.1 · WAL frame | **Conditional on NVMe.** Implement a versioned, length-checked aligned frame with checksums and explicit byte order. | Round-trip golden frames, truncate a frame, corrupt its header and payload separately, and confirm recovery rejects invalid data. |
| I §1.2 · Quorum replication | **Conditional on NVMe.** Fence owners and persist the full admission decision, dependencies and durable quorum position before replying. | Lose the leader and disk before and after the reply, retry on a successor, resume the stale writer and verify every acknowledged receipt and blob. |
| I §2 · JSON sidecar | **Step 21, E9** delivers exact search. Prototype the sidecar if the native index and decoded scan miss a documented semantic or cost target. | Compare authorized results with a decoded full scan. Measure index size, GETs, transferred bytes and tail latency by corpus. |
| I §2.1 · Binary layout | **Conditional on sidecar.** Encode a versioned superblock, checked section ranges, row-address domain and checksum. | Round-trip a golden file. Truncate or corrupt each section and verify fail-closed decoding or exact scan fallback. |
| I §2.2 · FST descriptor | **Conditional on sidecar.** Encode block, offset and length with explicit overflow representation. | Exercise field maxima, lengths of 1 MiB minus one and exactly 1 MiB, and invalid ranges. Verify recovered postings against the source rows. |
| I §2.3 · Range coalescing | **Conditional on sidecar.** Implement bounded merging against measured request overhead, bandwidth and the caller’s byte grant. | Compare separate and merged GETs at controlled gap widths and concurrency. Record charged gap bytes, P95 and the fraction completed in one or two GETs. |
| I §2.4 · Leaf boundaries | **Step 21, E9** verifies one decoded leaf per match. A positional index must reset position at each leaf and detect overflow. | Test a phrase within one leaf and split across adjacent leaves. For the index, exceed the leaf-ID field and check exact fallback. |
| II §1 · Hot-span arena | **Step 23, E11** implements a bounded release-aware run cache. A mutable Arrow arena is a conditional optimization. | Verify 10→6 correction, old and new cuts, cache hits, eviction and revocation. Time lookup and 200-span materialization separately to assess the source’s 200 ns and 85 µs claims. |
| II §2 · SIMD residual scan | **Step 21, E9.** A byte prefilter may reject a row only where the encoding proves decoded absence. Verify each retained candidate by path and leaf. | Compare exact IDs on escaped, wrong-path, denied and truncated inputs. Measure bytes/s/core and rejection fraction separately from end-to-end search for the 12 GB/s/core and 98% hypotheses. |
| III §1 · Newest-first top K | **Steps 19 and 22, E10.** Resolve visible revisions before pruning. Order by the full scoped key and bind the cursor to the pinned cuts. | Compare every page with exhaustive sorting under ties, late corrections and two projects. At production scale record unopened strata and GETs for the top 20. |
| III §2 · Scoped witnesses | **Stage H, step 27, E16.** Use one bit per complete existential clause on an authorized visible run and merge by scope. Fall back to the reference semijoin for unsupported shapes. | Compare returned entities and witnesses for same-run and split-run cases, hidden witnesses and 63/64/65 clauses. Measure scanned rows and peak memory. |
| IV §1 · Window correction algebra | **Step 24, E12.** Retain the prior contribution and publish both legs of each signed correction once. | Compare populations with independent batch truth under retries, moves between windows and a crash between staging the two legs. |
| IV §2 · Signed DDSketch | **Step 24, E12.** Version the bucket mapping, retain the prior bucket, and rebuild on expired history or incompatible mappings. | Check exact counts, zero and empty cases, and P50/P95/P99 within 1% on the fixture. Benchmark time and state bytes against rebuilding. |
| V §1 · Tiered identity deduplication | **Stage N** measures the exact identity path. Cuckoo and Ribbon filters are conditional accelerators. | Measure exact-lookup cost under production load. If the filters are trialled, measure false positives across all consulted segments, RAM and cold probes/s. Compare admissions through duplicate races and filter rebuilds. Record whether the source estimate of fewer than 110 probes/s holds. |
| V §2 · Per-subject erasure | **Step 25, E13** requires erasure of managed payloads. Key destruction is an implementation choice for independently erasable material. | Erase one subject with a prefix shared by a held subject. Read current and old pins and restore an earlier backup. Record suppression time and verified purge or key destruction separately. |
| VI §1 · FastCDC | **Step 25, E13.** Implement scoped chunk packs and compressed whole objects using equal input, compression and durability. | Verify byte parity after restart and compaction. After erasure, verify suppression for the erased subject and exact recovery for the held subject. Measure savings, GETs, CPU and latency on repetitive and low-reuse inputs for the proposed 75–90% savings. |
| VI §2 · Structural failure grouping | **Stage I, step 28, E17.** Add a versioned fingerprint of authorized, typed edges to the embedding candidate search. | Compare with embeddings alone on labeled failures. Score false groupings, stability after sibling reordering and time to correct diagnosis. |
| VI §3 · eBPF telemetry | **Stage J, step 29, E18.** Correlate opt-in subprocess events and permitted transport timing to known spans. | Compare against an instrumented workload. Report missed or misattributed children, CPU overhead, and first-data timing against the SDK-observed first token. |
| VI §4 · Deterministic tool replay | **Stage K, step 30, E19.** Index authorized pinned observations by call/attempt and argument digest. Keep historical reconstruction in the core API. | Repeat identical arguments at different attempts, exercise unmatched calls and revocation, and measure latency for the proposed sub-1-ms replay. |
| VI §5 · Arrow/WASM rendering | **Stage L, step 31, E20.** Feed paged Arrow data into a browser-side layout and renderer under the same access and page budgets. | Render a fixed 100,000-span tree on declared hardware. Report first visible page, full load, memory, dropped frames and frame-time percentiles against 60 FPS. |

The Part III overview also names `VisibleRunScanExec` without a separate numbered subsection. Apply the pinned domain and policy filters, then resolve visible revisions before ordered selection. Compare old and new release results after a correction and verify that a denied row cannot become a winner or witness. Steps 22–23 test the sealed path. Live MemWAL scanning has a separate framework gate.

### Earlier numbered framework decisions

The v0.10 review assigned the following numbers. Its decisions carry forward into framework v0.13. The MVP column records the scope of this edition. Stage G checks E9–E14 and E16–E20 from Stages H–L require local evidence. Stage N requires separate production evidence for E15. [Original decision register](Agent_Trajectory_Framework_v0.13.md)

| Original number and topic | Implementation and validation | MVP coverage |
| --- | --- | --- |
| 1 · Public receipt-cut SQL | Bind all relations and splits to a pinned cut or authorized cut set. Reopen a joined result after compaction and reject a cursor after partial revocation. | Sealed SQL exists. E10 covers multi-project list continuation. Full receipt-cut SQL needs its own test. |
| 2 · Validity codes in SQL and Arrow | Implement the seven versioned Arrow codes and corresponding SQL states. Round-trip missing, null, ambiguous and corrected values across replay. | E9 tests decoded searches. The public validity registry and corrected valid/invalid views require separate evidence. |
| 3 · Distributed join diagnostics | Expose partitions, exchange, memory grants and spill in the plan. Retry a failed executor and compare the joined multiset to batch truth. | Distributed joins have a separate capability gate. |
| 4 · Recovery of index builders | Persist build-unit checkpoints. Kill during staging and final merge, then compare rebuilt results and old pinned pages with the reference. | Existing publication crash tests cover the writer. Each builder needs its own recovery evidence. |
| 5 · Authorization on delivery and range accounting | Reauthorize every page or message and charge each issued range. Revoke mid-read and reconcile short reads, retries and exhausted scan budgets. | E9–E11 cover selected field/page/cache permissions. Full range accounting, streams and exports require additional tests. |
| 6 · Provenance across adapter upgrades | Store producer, instrumenter and mapping versions independently. Replay native, OTLP and import fixtures after an adapter upgrade and compare evidence hashes. | Baseline native/OTLP fixtures exist. The three-route upgrade test remains separate. |
| 7 · Latency clocks and read amplification | Correlate receipt, commit and read timestamps with observed object requests. Compare cold/warm projections and reconcile retries with the issued ranges. | Stage F supplies local measurements. E13–E15 add payload, journal and production-load measurements. |
| 8 · Live cuts during shard expansion | Preserve incarnation maps and pins during a split. Fence a stale writer and compare page hashes, receipts and dataset digests from a second process. | Live expansion and measured 5 PB operation have separate gates. |
| 9 · Live visibility and preliminary trace delivery | Check each live operator against a sealed result. Exercise WebSocket gaps, reconnects, reconciliation and revocation independently. | The MVP serves sealed reads. Live reads and preliminary subscriptions have separate gates. |
| 10 · Bounded ingestion flush and replicated receipt decisions | Trigger bounded flush by size, age or lifecycle events. Test leader-plus-disk loss around durable decisions, then retry the original token. | E14 checks segment admission and the MemWAL position trial. Replicated NVMe decisions need independent qualification. |
| 11 · Run previews and snapshot-aware caching | Key previews by scoped run, revision and policy. Exercise eviction, revocation and matches beyond the preview cap. | E9 tests full-field matching and E11 tests pinned cached corrections. The full preview-budget matrix remains separate. |
| 12 · Newest-first execution for run search | Use conservative bounds over the total sort key. Compare pages with an exhaustive sort under ties, revisions and hidden winners. | Stage F covers the local failed-runs index. E10 adds cross-project ordering and continuation. |
| 13 · Conditional JSON posting layouts | Compare native indexes and a leaf-aware scan first. Trial a sidecar when needed and test incomplete coverage, negative searches and actual bytes per GET. | E9 requires exact decoded search. The physical sidecar has a separate cost and correctness decision. |
| 14 · Optional negative filters for identity lookups | Place Cuckoo/Ribbon filters ahead of the exact directory. Force stale filters, failed inserts and concurrent duplicates, then compare identities and cold probes. | I01 retains exact admission. Filter deployment depends on a measured benefit. |
| 15 · Aggregate corrections on the bounded Rust worker | Atomically apply prior and replacement contributions. Retry a correction, interrupt a cross-window move, and compare counts and quantiles to batch truth. | E6 covers error counts. E12 covers signed latency buckets and fallback rebuilds. |
| 16 · Shadow Vortex reads on hot run data | Mirror a disposable projection. Compare ordered values, deletion and authorization under compaction, then drop the shadow and read from Lance. | Vortex has separate correctness and cost gates. |
| 17 · MCP investigation and optional failure groups | Expose governed queries and pinned regression exports through MCP. Compare native/MCP results across revocation and evaluate grouping on labeled failures. | E17 qualifies structural failure groups and E19 qualifies MCP recorded-response replay. The remaining MCP investigation tools have separate product gates. |
| 18 · Rust and Arrow conformance package | Build the locked workspace, reopen old Arrow fixtures and round-trip multi-shard and multi-domain cuts through two processes. | The conformance crate exists. Each advertised schema, descriptor and capability needs fixture evidence. |
