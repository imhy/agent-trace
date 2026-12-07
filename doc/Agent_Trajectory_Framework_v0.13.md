# Agent event tracing, storage and processing framework — v0.13

**Reviewed requirements, Rust system design and validation plan · v0.13 · 5 December 2026**

Start with the [component map](#components-and-responsibilities) for the path from durable receipt to queryable release. The storage contract lists the [Lance index requirements](#lance-index-requirements).

**Architecture decision.** Start the prototype with direct Rust ingestion, HA PostgreSQL metadata, and committed reads from sealed or materialized Lance releases. Use indexed Lance scans for retrieval and Rust DataFusion for joins and aggregates. The implemented baseline uses the object-plus-catalog segment journal. MVP v0.5 also requires a qualified replicated NVMe backend. Stage D observed ambiguous per-request physical positions with OSS Lance MemWAL 14.0.3. Part II §4.3 records the evidence and the condition for a new trial. Serving committed queries from active MemTables is a separate capability, `LIVE_MEMWAL`. Enterprise remains an optional deployment. The 100,000 events/s and 1 PB targets require qualification on the selected configuration.

**Required MVP work.** Stages G–L implement E9–E14 and E16–E20 on the baseline. MVP plan v0.5 selects the v0.9 engineering blueprints for mandatory implementation in Stage M (E21–E29), including designs described as conditional in the general framework. Stage N smoke-tests and benchmarks every implementation. Stage O scores E15 on the qualified build. Deployment choices follow the measured results. [Current MVP plan and dependencies](Agent_Trajectory_MVP_Implementation_Plan_v0.5.md#execution-order-and-stage-dependencies)

| Exit check | Required MVP behavior | Owning section |
|---|---|---|
| E9 | Exact decoded JSON search on the authorized field and path | [IV §2](#conditional-json-posting-layouts) |
| E10 | Collision-free newest-first pagination across two authorized projects | [IV §3](#newest-first-execution-for-run-search) |
| E11 | Correct downward revisions on cached and pinned reads through eviction | [II §5](#run-previews-and-snapshot-aware-caching) |
| E12 | Signed latency-bucket corrections and a fenced rebuild path compared with batch truth | [II §6](#aggregate-corrections-on-the-bounded-rust-worker) |
| E13 | Scoped FastCDC and compressed whole-payload storage compared on paired inputs | [II §5.1](#51-sizing-text-voice-and-video-traces) |
| E14 | Reproduce the journal position trial and the single-host segment-journal baseline | [II §4.3](#43-choosing-storage-for-the-receipt-journal) |
| E16 | Scoped witness queries with same-run and separate-clause semantics | [Stage H](Agent_Trajectory_MVP_Implementation_Plan_v0.5.md#stage-h--scoped-witness-queries) |
| E17 | Policy-scoped structural failure grouping on labeled traces | [Stage I](Agent_Trajectory_MVP_Implementation_Plan_v0.5.md#stage-i--structural-failure-grouping) |
| E18 | Opt-in Linux eBPF capture checked against instrumented events | [Stage J](Agent_Trajectory_MVP_Implementation_Plan_v0.5.md#stage-j--opt-in-ebpf-capture) |
| E19 | Deterministic recorded-response replay for a pinned call and attempt | [Stage K](Agent_Trajectory_MVP_Implementation_Plan_v0.5.md#stage-k--deterministic-tool-replay) |
| E20 | Paginated Arrow/WASM trace rendering measured in a real browser | [Stage L](Agent_Trajectory_MVP_Implementation_Plan_v0.5.md#stage-l--arrowwasm-trace-viewer) |
| E21–E29 | Implement each physical blueprint, pass its public-path smoke fixture and score its benchmark | [Stage M blueprint requirements](Agent_Trajectory_MVP_Implementation_Plan_v0.5.md#stage-m--engineering-blueprint-implementation) |
| E15 | Production mixed-load, capacity and recovery qualification after local smoke tests and benchmarks | [Stage O](Agent_Trajectory_MVP_Implementation_Plan_v0.5.md#stage-o--production-performance-on-the-mvp) |

**Deployment options (20 November 2026).** Direct Rust ingestion and projection are the reference deployment. Part II §4.1 covers a forwarding-only Ray Serve gateway. Part II §4.2 describes an optional Ray deployment that also hosts the Rust journal writers and projection workers as actors, with independent scaling and recovery.

**Journal and media sizing.** The 2,000-byte mean is a synthetic metadata workload. Part II §5.1 defines text, audio and video workloads and receipt semantics for media segments. Part II §4.3 defines the durability and performance comparisons for the replicated NVMe journal.

**Export format amendment (20 November 2026).** Lance stores the authoritative trace data. The columnar exporter defaults to Parquet and may offer Vortex for a qualified consumer. Choose a file format per dataset job. Part II §7.1 defines the switch, manifest and acceptance tests.

**Version v0.10 · design decisions.** This edition extends the complete v0.8 specification with the accepted portions of the 18 v0.9 proposals. The native Rust pipeline writes authoritative Lance releases. The first investigation workflow finds the latest failed runs, opens a bounded trace preview, and searches the complete permitted payload. Optional capabilities below have independent release tests. Performance figures are qualification targets until measured.

**Version v0.11 · scoped corrections.** This edition closes the multi-domain live-cut, atomic-publication domain-closure, G1 ownership and terminology/planning findings. The standalone competitor comparison (now [v0.12](./Agent_Trajectory_Competitor_Comparison_v0.12.md)) supplies the broader architecture and benchmark comparison. It does not alter the sealed-first CORE decision or enable any optional profile by default.

<a id="v012-review-baseline"></a>

**Basis of the 22 November 2026 comparison.** Framework v0.12 specified sealed Lance reads and a MemWAL-first qualification trial, with the object-plus-catalog segment journal as its fallback. It treated the replicated NVMe journal, JSON sidecar and tiered identity filters as conditional experiments. The prototype built the segment path first. The separate Stage D report records what the MemWAL trial established, and the v0.5 plan identifies the designs subsequently required for the MVP. Git revision `c2dc791` preserves the reviewed edition. [Comparison reference contract](Agent_Trajectory_Competitor_Comparison_v0.12.md#3-the-v012-reference-contract-used-for-comparison) · [Stage D findings](Agent_Trajectory_MemWAL_Trial_v0.1.md) · [Current blueprint requirements](Agent_Trajectory_MVP_Implementation_Plan_v0.5.md#stage-m--engineering-blueprint-implementation)

**Version v0.12 · validation corrections.** This edition records a completeness and correctness review of v0.11 and its companion comparison. It closes one planning contradiction, four under-specified design contracts, two traceability gaps and several dated external facts. It adds no capability profile, does not alter the sealed-first CORE decision and enables no optional profile by default. The companion [competitor comparison v0.12](./Agent_Trajectory_Competitor_Comparison_v0.12.md) carries the re-verified source register. Mechanical checks of v0.11 passed: every internal anchor resolves; JSON-01–20, SCH-01–73, DWS-01–12, Q01–Q16 and I01–I19 are each defined exactly once; the Part VI roster recounts to 76 + 194 = 270 repositories with 34 `langsmith` names; and the capacity arithmetic in Part I §5 and Part II §§5, 5.1 and 10 reproduces.

| v0.12 item | Finding in v0.11 | Resolution and location |
|---|---|---|
| V01 · Delivery baseline | P0S depends on the two-week P0 baseline, yet the P1–P5 week numbers assumed P0S also ended in week 2. | Count P1–P5 from the P0S exit. [V §1](#delivery-baseline-relative-to-p0s-exit) |
| V02 · Speed-gate margin | Absolute targets sit at about 0.80× the published reference, the same value the gate requires of the *upper* confidence bound. The primary gate is P95; the public table gives P50 and P99. | Engineering budget rule and pilot P95 baselines. [V §2](#engineering-budgets-behind-the-speed-gate) |
| V03 · Freshness by profile | The ≤2 s committed-run and ≤3 s indexed-hit gates named no profile, while sealed-first CORE promises 60 s. | Freshness ladder and seal-cadence cost. [I §5](#freshness-ladder-by-profile) |
| V04 · Closure versus transitive invalidation | The atomic write set included downstream invalidations, so a dependent query in another release domain always forced reject or replan. | Closure per output relation; durable invalidation outbox and inbox; placement on movement-invariant keys. [II §6](#cross-query-invalidation-and-output-domain-placement) |
| V05 · Descriptor digests | `cut_digest`, `set_digest` and `statement_digest` had no canonical form or hash function. | Canonical JSON, SHA-256 and type tags. [IV §1](#canonical-form-and-digests-for-cut-descriptors) |
| V06 · Control-plane write budget | Per-range quota debits and per-batch receipts had no stated store or write-rate budget. | Leased grants, batched settlement and a frozen write budget. [II §8.1](#ledger-placement-and-the-control-plane-write-budget) |
| V07 · Traceability | Seven requirement families exist only as ranges; SEC-02 had no named gate. | Family-level traceability matrix. [V §3](#3-requirement-traceability) |
| V08 · Risks and provenance | No risk register; five provenance links resolve only inside one private account. | Risk register and artifact provenance. [V §4](#4-risk-register-and-artifact-provenance) |
| V09 · Dated external facts | SmithDB self-hosting, the Lance release cadence, the GenAI conventions, ATIF and Arroyo had all moved since the cited evidence. | Dated notes in I §§2–3, IV §§1–2 and VI §1; source register in the comparison. |

**v0.10 review decisions, carried forward.**

| Review item | Decision in v0.10 | Design and acceptance test |
|---|---|---|
| 1 · Public receipt-cut SQL | Adopt syntax for qualified reads | [II §7.2](#public-receipt-cut-sql) |
| 2 · Validity codes in SQL and Arrow | Adopt a stable encoding | [II §6.1](#validity-codes-in-sql-and-arrow) |
| 3 · Distributed join diagnostics | Extend the existing join contract | [II §7.2](#distributed-join-diagnostics) |
| 4 · Recovery of index builders | Apply recovery limits to each builder | [II §5.2](#recovery-of-index-builders) |
| 5 · Authorization on delivery and range accounting | Extend the current policy and quota rules | [II §8.1](#authorization-on-delivery-and-range-accounting) |
| 6 · Provenance across adapter upgrades | Add a cross-version fixture | [II §3](#provenance-across-adapter-upgrades) |
| 7 · Latency clocks and read amplification | Instrument each user-visible stage | [II §10.1](#latency-clocks-and-read-amplification) |
| 8 · Live cuts during shard expansion | Extend the existing 5 PB rehearsal | [II §10.2](#live-cuts-during-shard-expansion) |
| 9 · Live visibility and preliminary trace delivery | Qualify live reads and WebSockets separately | [IV §1](#live-visibility-and-preliminary-trace-delivery) |
| 10 · Bounded ingestion flush and replicated receipt decisions | Adopt batching and gate the journal | [II §4.3](#bounded-ingestion-flush-and-replicated-receipt-decisions) |
| 11 · Run previews and snapshot-aware caching | Adopt previews and gate the hot cache | [II §5](#run-previews-and-snapshot-aware-caching) |
| 12 · Newest-first execution for run search | Adopt for a proven total order | [IV §3](#newest-first-execution-for-run-search) |
| 13 · Conditional JSON posting layouts | Prototype for measured gaps in native Lance | [IV §2](#conditional-json-posting-layouts) |
| 14 · Optional negative filters for identity lookups | Defer deployment and measure I01 | [IV §2](#optional-negative-filters-for-identity-lookups) |
| 15 · Aggregate corrections on the bounded Rust worker | Adopt with aggregate-specific correction rules | [II §6](#aggregate-corrections-on-the-bounded-rust-worker) |
| 16 · Shadow Vortex reads on hot run data | Trial a disposable projection | [II §7.1](#shadow-vortex-reads-on-hot-run-data) |
| 17 · MCP investigation and optional failure groups | Adopt the optional API and evaluate grouping separately | [III §3](#mcp-investigation-and-optional-failure-groups) |
| 18 · Rust and Arrow conformance package | Deliver first in P0 | [II §9](#rust-and-arrow-conformance-package) |

[Previous complete design, v0.8](https://chatgpt.com/library?file_id=libfile_fde3_f-25a078983f60819195fb1a276a582eb1_805d9f63ea4c819182d6c0dd070c1cda&account_id=personal) · [Adoption review and reference checks](https://chatgpt.com/library?file_id=libfile_fde3_f-6a571ecc2e608191bcdcc9179f3e714d_805d9f63ea4c819182d6c0dd070c1cda&account_id=personal)

**Baseline requirements carried forward from v0.8**


| Review finding | Established v0.8 contract | Contract and gate |
|---|---|---|
| 1 · Public SQL | Publish the Flight SQL capability table, grammar, parameter types, examples and failure behavior by mode. | Part II §7.2, G2/G3 |
| 2 · Continuous validation | Let authorized users validate admitted projections and publish versioned valid and invalid views with reasons. | Part II §6.1, G2 |
| 3 · Historical joins | Qualify a bounded single-worker three-table join. Qualify a shuffled cross-shard join separately. | Part II §7.2, G3/G5 |
| 4 · Maintenance recovery | Persist completed rewrite/build units and bound recomputation after a worker crash. | Part II §5.2, G3/G5 |
| 5 · Access and quotas | Combine role grants with trusted attributes. Reserve tenant scan bytes before dispatch. | Part II §8.1, G3/G4 |
| 6 · Producer provenance | Map producer and instrumentation versions separately across native, OTLP and batch imports. | Part II §3, G1 |
| 7 · Operations | Give jobs and operators shared definitions for bytes scanned, quota charges, checkpoint duration, export rate and attributable cost. | Part II §10.1, G3/G5 |
| 8 · Expansion | Preserve old cursors, receipt lookup, public identities and training datasets through a measured shard move. | Part II §10.2, G5 |
| CORE search workload | Time a selective scalar status lookup. Phrase, deep literal and scoped witness searches belong to OBSERVABILITY. | Part I §5 and Part II §7.2, G3/G5 |
| Receipt coordinates | Express public cuts as next batch exclusive and check both source and derived progress. Define v1 compatibility and the abort-hole fixture. | Part IV §1, G1/G3 |

[Platform requirements v0.3](https://chatgpt.com/library?file_id=libfile_fde3_f-248a8b67b3b081919007b5f0a1e3b77f_805d9f63ea4c819182d6c0dd070c1cda&account_id=personal) · [Requirements gap review of v0.7](https://chatgpt.com/library?file_id=libfile_fde3_f-48ae6248c9d0819183e108418d06350c_805d9f63ea4c819182d6c0dd070c1cda&account_id=personal)

1. [Part I — Requirements and validation](#part-i--requirements-and-validation)
2. [Part II — Rust system design](#part-ii--rust-system-design)
3. [Part III — Competitive requirements and query coverage](#part-iii--competitive-requirements-and-query-coverage)
4. [Part IV — LanceDB-first technical design](#part-iv--lancedb-first-technical-design)
5. [Part V — Implementation and qualification](#part-v--implementation-and-qualification)
6. [Part VI — LangChain repository audit](#part-vi--langchain-repository-audit)

**Normative and historical content.** Part I §§2–6, Part II, Part III §§2–3, Part IV and Part V are the current contract. The v0.8 through v0.12 review tables above, Part I §1, Part III §1 and Part VI record earlier reviews and a historical audit. Where they disagree with a current section, the current section governs.

## Part I — Requirements and validation

**Decision.** Build a Rust framework around replayable input, versioned columnar tables and independently scheduled stream and batch processing. Keep the 1 PB production gate and a documented path to 5 PB. The initial open-source profile uses one qualified object-durable journal implementation, HA PostgreSQL release metadata, Lance tables, DataFusion/Flight SQL and deterministic batch-aligned workers. Production P0S/G0 qualifies the selected journal and its failure model (Part IV §1). The MVP selected the segment journal following the Stage D position trial (Part II §4.3). The native Rust worker owns the first release. The optional Arroyo integration is deferred. Ballista, analytical accelerators and the Rust-only control plane have independent gates. Production throughput, availability, recovery and capacity remain qualification targets. The dated single-host MVP measurements in Part II §4.3 apply to the recorded workload.

**Scope.** This specification uses v0.8 as its complete baseline and supersedes the intervening v0.9 proposal. It covers instrumentation intake through trace reads and learning exports. It applies to any agent runtime, including event-driven multi-agent systems. A run may contain parallel calls, retries, continuations and asynchronously linked work. Trace replay means reconstructing recorded evidence. Executing tools or reproducing a remote model's behavior is outside this contract.

**Reading the contract.** MUST is a release condition for the applicable capability. SHOULD permits a recorded exception. MAY is optional. A *proposed target* is a candidate workload/SLO to calibrate before production qualification. Part II specifies implementation choices, failure protocols and a delivery sequence. The detailed JSON, evolution and optional DWS controls are retained below for independent use of this document. The SQL Gateway MUST advertise only capabilities whose profile gates have passed; an unavailable distributed join, fast Arroyo output or accelerator is an explicit capability state, not a silent correctness or freshness degradation.

### 1. Historical validation of v0.4 carried forward

Part III preserves the v0.5 audit and the resulting v0.6 requirements. The table below records earlier decisions that still explain the current contracts.

| Area in v0.4 | Verdict | Evidence or failure case | Resolution in v0.5 |
|---|---|---|---|
| Raw evidence, identity, releases and learning governance | Retain | Capture provenance, independent actions with identical payloads, fenced releases and authorized retained-input reproduction are necessary and internally consistent. | Preserve these contracts and their existing acceptance fixtures. |
| Fast output and late repair (STR-04–06, Part II §6) | Correctness gap | A stream update computed without a late fact can overwrite a repaired value. Conversely, a static repair overlay can omit new events arriving after the repair. | Introduce per-output-key arbitration, repair ownership, fenced fast writes, authoritative forwarding of subsequent changes and verified handback. Define transitive invalidation and `reconciled_cut`. |
| Initial implementation breadth | Simplify | Building two catalogs, two committed stream engines and distributed query support concurrently obscures the central release protocol. | Select one reuse-first topology for G1. Keep Arroyo, Ballista and the Rust-only control plane behind independent capability gates. |
| Identity retention and erasure (ING-03, dedupe lifetime) | Incomplete lifecycle | Exact long-horizon dedupe can require prohibitive metadata and can conflict with physical erasure of identity history. | Define active/sealed/reactivated scopes, horizon outcomes, lookup budgets and post-erasure retry behavior. Privacy takes precedence; exact dedupe is never silently claimed outside its promise. |
| Arroyo checkpoints and availability | Qualification required | Open-source state is memory-resident, late events behind watermarks are dropped and the controller has deployment-specific HA limits. | Start committed results on the bounded deterministic path. Promote Arroyo only after source/sink/checkpoint, controller-loss, state-capacity and upgrade tests pass. [Arroyo concepts](https://www.arroyo.dev/docs/concepts/) · [Arroyo architecture](https://www.arroyo.dev/docs/architecture/) |
| Metadata-domain scaling | Add hard bounds | Global releases, unbounded retry tokens or dataset pins on entire upstream histories can saturate the catalog before data scans do. | Scope commit domains, compact sealed receipt directories, bound token horizons and pin only reachable dependency closures. Test projected retention populations and populated-catalog recovery. |
| Distributed Ballista execution | Extend gate | Correct plan codecs do not by themselves restrict custom per-partition scan nodes when stages are split. | Require partition-slicing support, forced stage splits, shuffle-loss tests and exact single-node comparison before enabling distributed joins. [Ballista extensions](https://datafusion.apache.org/ballista/user-guide/extending-components.html) |
| Strict JSON extraction and indexes | Close semantic gap | Lance JSON conversion behavior can differ from the platform's no-implicit-coercion contract; segment coverage alone does not prove exact validity coverage. | Add explicit extraction validity states, exact residual evaluation and index fallback for ambiguous/overflowing values. [Lance JSON](https://lance.org/guide/json/) |
| Authorization and platform upgrades | Add contracts | Tenant alone is not a sufficient cache/ticket scope, and schema evolution does not cover mixed software versions or checkpoint upgrades. | Bind principal/purpose/policy fingerprints and add rolling-upgrade, catalog-migration, RPC and rollback tests. |
| Capacity targets and component cautions | Retain | Logical/physical byte separation, measured 1 PB and measured-or-modelled 5 PB claims remain sound. Fluvio acknowledgement caveats still make it optional rather than the default journal. | Preserve the byte census and workload recipe; add identity/catalog/recovery populations to G5. [Fluvio consistency](https://www.fluvio.io/docs/latest/fluvio/concepts/data-consistency/) |

#### v0.7 review decisions carried forward

The v0.7 review supported beginning P0/P1. Production qualification and comparative claims require the corresponding measured gates.

| Review comment | Design decision | Where to implement or verify |
|---|---|---|
| C01 · Committed reads | CORE publishes sealed releases. A live scan must consume a portable receipt cut before selecting results. | Part IV §§1, 3, G1/G3 |
| C02 · Stale writers after WAL collection | Retain physical collision evidence and coordinate deletion with catalog pins. Exercise a stalled writer after takeover and GC. | Part IV §1, G0/G1 |
| C03 · Delivery ownership | P2S delivers bounded streaming, repair and subscriptions. P4 consumes corrected output after G2. | Part V §1 |
| C04 · Comparative evidence | Preregister paired experimental units, tail precision, failure handling, simultaneous bounds and customer TCO. | Part V §2 |
| C05 · Petabyte trial | Match the initial physical layout to smaller organic runs before starting the trial clock. | Part I §5, G5 |
| C06 · Online rules | Version the rule once. Bind the input release and invocation to each evaluation. | Part III §3, MON-03 |
| C07 · Audit provenance | Preserve the recovered roster and evidence, identify unavailable originals and define immutable capture for the next audit. | Part VI §4 and companion archive |
| C08 · Qualification status | The title and release decision distinguish reviewed design from measured production evidence. | This page, Part V §§1–2 |

### 2. Input, identity and evidence

| ID | Required behavior | Acceptance oracle |
|---|---|---|
| IMPL-01 | All framework-owned servers, SDK reference implementation, connectors, workers, migration tools and export jobs MUST be implemented in Rust. SDK clients and upstream producers may use any language. The bill of materials MUST identify external services, native libraries, licenses, exact versions and build hashes. The initial reuse-first profile permits external HA PostgreSQL and infrastructure services. The optional Ray profiles may use Python adapters for transport and actor lifecycle under Part II §§4.1–4.2. Authentication, durable acceptance, trace processing and release publication use the shared Rust implementation. An exclusively Rust service-process profile is optional, MUST remove external non-Rust control services and MUST pass the same public contract fixtures independently. | Build locked release binaries and run the same public contract fixtures for each advertised profile. The Rust-only control plane is not a G1 dependency, and a design-only profile cannot be advertised as shipped. |
| ING-06 | Provide a reference direct Rust listener and an optional external Ray Serve gateway profile for native HTTP batches and OTLP/HTTP traces. Each advertised route, including the optional actor-hosted profile in Part II §4.2, MUST apply the same authenticated evidence, acceptance, retry and publication contracts. Qualify Ray OTLP/gRPC separately with the standard trace service. | Replay identical inputs on both routes. Lose a reply after commit, saturate the gateway, and compare durable receipts, protocol outcomes and visible traces under the advertised identity guarantees. |
| ING-01 | Accept native versioned event batches, OTLP/gRPC and OTLP/HTTP trace exports, OpenInference/GenAI mappings, ATIF/JSON batch imports and governed blobs. Support OTLP logs carrying linked agent events as an additional input. Document other OTLP signals and wire encodings by endpoint. Normalize only fields covered by a named mapping. | Cross-language fixtures, nested OTLP events/links, a legacy ATIF document, partial rejection, an unknown but preservable extension and an externalized media object. |
| ING-02 / EVT-01 | Carry authenticated tenant/project, source namespace, event/receipt identity, schema/fingerprint, event/observed/ingest times, event kind, trace/span IDs, parent/links, trajectory/run/session, attempt, producer epoch/sequence where present, sampling/completeness, classification and payload references. Keep native IDs and their types. Missing source values remain distinguishable from assigned values. Record producer name/version and instrumentation name/version separately under Part II §3. | A single session with two trajectories and overlapping producer sequences remains separable. A sampled OTLP trace has no fabricated start, token list or missing parent. |
| ING-03 / EVT-02 | Delivery is at least once. Every accepted receipt MUST be recoverable by immutable source coordinates. The normalized view MUST fold stable source keys exactly within the advertised identity scope and retained identity horizon. Outside that promise it MUST return an explicit out-of-horizon, restricted-reimport or weaker-dedupe disposition. A conflict between the same key and different content MUST produce a conflict record. Anonymous inputs get receipt identity and a stated weaker dedupe class. A content digest alone MUST NOT collapse independent actions. | Replay a partition twice, retry one event at a new offset, cross an identity horizon, send two identical tool calls with different IDs and send a conflicting reuse. Verify counts independently for receipts, logical events and conflicts; no path silently upgrades weaker dedupe to exact dedupe. |
| ING-04 | Raw preservation MUST be independent of normalization success, streaming progress, indexing and window closure. For admitted content, define exact bytes at a named capture boundary and their digest. Raw storage obeys the ingress capture policy. If the policy transforms content, preserve the permitted representation with its transformation descriptor. | Parse and re-export allowed high-precision JSON and permitted binary input. Sensitive material excluded before persistence cannot appear in storage, quarantine or dead-letter output. |
| ING-05 / ACK-01 | Success MUST mean every accepted unit and referenced payload is durable against the published fault model. Specify permanent reject, durable quarantine, partial accept, unknown outcome and retryable backpressure. A degraded replication policy MUST NOT silently weaken this guarantee. | Kill the gateway after commitment and before reply, lose a broker/node, stop the raw writer, retry a partial batch and exhaust a tenant quota. Reconcile the client acceptance ledger. |
| EVT-03 | Represent span lifecycle, model call and completion, tool call/result with attempt, agent spawn/join, message send/receive, handoff, cancellation, checkpoint/resume, evaluation and delayed reward as typed facts or mapped extensions. Preserve causal links across traces within visibility policy. | A fan-out/fan-in run with a retry, a late parent and a dangling cross-trace link reconstructs predictably. Reordered ingestion preserves causality. |
| EVT-04 | Define open/terminal/incomplete/conflict states, revision precedence and missing data. A timeout MAY mark an incomplete projection. A later valid fact MUST be incorporated as a new revision. Sampling, truncation, filtered content and provider omission MUST be distinguishable where the producer supplies the reason. | Compare incremental and full reconstruction on out-of-order span snapshots, repeated terminal facts, clock skew, orphans and cycles. |
| EVT-05 | Define active, sealed and reactivated identity scopes, the identity horizon, cross-epoch lookup and maximum cold lookup levels. Specify retry behavior after identity-history erasure. A legally permitted suppression token MAY reject a retry; otherwise the outcome MUST use restricted re-import or an explicitly weaker dedupe class. Privacy deletion MUST take precedence over exact-dedupe retention. | Seal and reactivate a long trace, reshard its keys, exceed the lookup budget and retry after erasure. No prohibited identity material is retained solely to improve deduplication, and no silent duplicate or rejection occurs. |

OTLP success and retry behavior must conform to the selected transport. In particular an exporter receiving populated `partial_success` must not retry the entire request. The receiver must distinguish temporary inability to persist from permanently rejected spans. A native API may return finer per-item receipts. [OTLP specification](https://opentelemetry.io/docs/specs/otlp/) · [OpenInference conventions](https://arize-ai.github.io/openinference/spec/semantic_conventions.html) · [GenAI semantic conventions](https://opentelemetry.io/docs/specs/semconv/gen-ai/)

The GenAI conventions are not yet a stable target. They moved out of the core semantic-conventions repository into a dedicated one with release v1.42.0 on 12 June 2026, and every `gen_ai.*` signal remained at Development status when checked on 22 November 2026. An adapter mapping therefore pins the GenAI convention revision it implements, separately from the core convention version, and a renamed or re-homed attribute is a new mapping version under ING-01.

### 3. Storage, processing and public interfaces

| ID | Requirement | Pass condition |
|---|---|---|
| STO-01 | Maintain independently governed raw receipts/quarantine, normalized events, span/trace state, causal edges/replay, payload metadata, scores/rewards, features, continuous results and dataset manifests. | Rebuild logical outputs and indexes from retained canonical inputs and pinned transformations. Verify absence reasons for policy-excluded evidence. |
| STO-02 / PUB-01 | A published release MUST bind exact shard/table versions, source frontiers, dependency releases, schema/transform versions, blob references and publication identity. Atomic read visibility and gap-free source progress are required within the release domain. Commit domains MUST be scoped to actual dependencies; no global ingestion barrier or global release head is permitted for ordinary writes or compaction. | Crash, replay, concurrent compaction and concurrent readers produce either the preceding or the succeeding release. A stale writer cannot publish, and unrelated tenant/partition domains continue without a global fence. |
| STO-03 / SCALE-04 | Use columnar projection, bounded shards/manifests, tenant/time/hash pruning, trace locality, external payloads, tiered compaction and non-rewriting logical deletes or equivalent. The ordinary trace/filtered-read path MUST have an explicit metadata I/O budget independent of unrelated historical data. | Cold and warm replay against tenfold unrelated history. Explain touched manifests, data files, blob bytes and object requests. Dedicated large scans report proportional work. |
| STO-04 | Lance MUST own every physical index over trace data. Support versioned trace directories, scalar/path indexes and file statistics. Require exact lexical and path-aware search over the approved tracing fields under Part III. Select the physical indexes by measured workload. Vector and supplementary skipping indexes remain optional. Every index MUST identify covered segments, source version, configuration and completeness. Exact JSON indexes MUST additionally cover applicable extraction-validity classes or provide an exact residual fallback. Maintenance job progress and restart bounds follow Part II §5.2. | A deliberately incomplete/stale index or ambiguous JSON value produces the correct SQL result by fallback or a declared error; an approximate vector search reports its coverage/recall profile. |
| STO-05 / GOV-01 | Corrections append versions. Retention, subject erasure and legal hold are separate operations. Gate all reads on current permissions. Track logical suppression, managed physical purge and external-copy status separately. | Query an old snapshot, use a cached page token, rebuild a replica, restore a backup and try a managed export after revocation. |
| STO-06 / SCALE-05 | Journal partitions MUST commit receipts independently. Release heads, schema/policy preconditions and output arbitration MUST use bounded dependency domains. Retry tokens MUST have an advertised horizon; sealed receipt ranges MUST compact into immutable directories; dataset pins MUST retain only their reachable dependency closure rather than entire upstream histories. | Measure hot-domain contention, token lookup after compaction, release-root depth, pin debt and recovery at projected retention populations. A tenant policy change does not abort unrelated writers. |
| SQL-01–03 | Provide one governed catalog and SQL API for snapshot reads, continuous definitions, derived tables, dataset jobs and `EXPLAIN`. Support bind parameters, Arrow-native streaming results, resumable pages/jobs, progress, cost accounting and cancellation. Specify separate SQL dialect features and result metadata by mode. Result metadata MUST expose the execution profile, authoritative output owner where relevant and `reconciled_cut`. Part II §7.2 defines the public dialect by mode. Job status reports scan and quota counters under Part II §10.1. | Flight SQL client runs a prepared query; a cancelled distributed job releases quotas; a stale ticket cannot bypass policy. Unsupported syntax or an unqualified engine capability returns a capability error. |
| STR-01–03 | Support event-time tumbling/hopping windows, filtering, grouping, bounded joins and keyed changes for approved use cases. Bind watermarks, idleness, lateness, state TTL, quotas and output mode. Reject unbounded state plans. The raw path never depends on those bounds. `closed` means watermark-closed, not immutable. User-defined SQL validation and normalization operate on the governed input and can expose reason-coded invalid outputs under Part II §6.1. | An idle partition resumes, a future clock jumps, a tool result arrives days late and a hot key exceeds quota. State remains bounded and corrections are observable. |
| STR-04–06 / PUB-02 | Persist queryable fast bases and authoritative repair overlays with explicit per-key ownership. A repair MUST fence fast publication for every affected output key before becoming visible; subsequent changes remain on the authoritative repair path until verified handback. Keyed replacement or explicit retraction MUST converge to an independent batch oracle, including transitive downstream invalidation. Live positions, committed versions and `reconciled_cut` MUST be explicit; a timestamp alone is insufficient. | Lose a worker between checkpoint and output publication; race a repair with new fast events for the same key; restart a disconnected subscriber; verify that fenced writes never become visible and committed counts, sums and distinct keys equal batch. |
| BAT-01–04 | Support analytical joins/aggregates, JSON, async scans and exact snapshot reads. Provide indexed latest-N, lookup, paginated trace replay, ancestry/descendants, session continuations and subagent links. Full-text, exact literal and path-aware predicates MUST be available on the approved observability surface. Vector similarity MAY be enabled as a separately qualified capability. Qualify the bounded CORE equijoin and gate distributed shuffle separately under Part II §7.2. | SQL and trace API see the same release. A multi-day trace with 100k events paginates while compacting. Equal sort keys, missing parents and graph cycles terminate deterministically. |
| ML-01–02 | Pin all input cuts, transform/UDF/code digests, schemas, split rules, evaluator/label versions, seeds, output sort/partition rules and checksums. Freeze train/eval/test membership by leakage group with time cutoff. Record authorization and current revocation status. | Rerun a retained authorized release after schema evolution and changed parallelism. Match logical row hashes; byte-for-byte reproduction additionally requires pinned serializers, ordering and compression. |
| ML-03–05 | Export ATIF and versioned SFT/RL datasets. Preserve tool definitions/calls, effective context and compaction boundaries, policy/tokenizer versions, token IDs, masks, logprobs, environment refs and delayed rewards when captured. Exclude copied steps as SFT targets, deterministic dispatch and opaque multi-call rows from per-call training; record exclusion counts. Mark unavailable evidence. | Golden ATIF round trips; context-only inputs never become supervised targets. A masked RL row with invalid length/alignment is rejected with reason. GPU training is external. |
| ML-06 | Columnar dataset exports MUST resolve and record a physical file format per job. Parquet is the default. Vortex is optional for qualified readers. | Parquet and Vortex yield identical ordered logical rows on the supported corpus. A request for a disabled format returns an explicit error. Both representations appear in revocation and purge inventories. See Part II §7.1. |

The ATIF adapter binds a named format revision, its documented defaults and explicit adapter extension fields. It must distinguish absent optional flags from SQL `NULL` comparisons that would discard valid rows. [Harbor ATIF RFC](https://github.com/harbor-framework/harbor/blob/main/rfcs/0001-trajectory-format.md)

Harbor's documentation identified ATIF-v1.8 as current on 22 November 2026. v1.8 adds audio content parts; v1.7 added embedded subagent trajectories and per-document trajectory IDs. Several third-party producers still emit v1.7, so the adapter matrix covers at least v1.7 and v1.8 on import and names the revision on every export. [Harbor ATIF documentation](https://docs.harborframework.com/agents/atif)

### 4. Security, recovery and operational ownership

- **SEC-01.** Authenticate at ingress and query. Bind tenant and project to identity. Enforce row, field, path, blob and purpose restrictions in the gateway, workers, indexes and exports. Cache and ticket keys include tenant, principal or authorization fingerprint, purpose, row/field policy fingerprint, snapshot, policy epoch and projection. Audit access, administrative changes and exports with content-safe logs.
- **SEC-02.** Encrypt data in transit and at rest, scope keys/references by tenant or stricter policy domain, and segregate hold-only access. Ingress limits apply before durable capture. Subject and artifact inventory must include raw frames, blobs, acknowledgements journal, quarantine, DLQ, stream checkpoints, repair overlays and dirty-key state, caches, replicas, backups and exports. Managed erasure jobs must expose deadline, owner, receipts and exceptions.
- **SEC-03.** Set per-tenant limits for request size, recursion, compressed expansion, CPU, memory, spill, state cardinality, object requests, egress and query concurrency. Reserve resources for raw commits and recovery. Apply deny-overrides RBAC/ABAC, revocation and per-tenant scan allowances as defined in Part II §8.1. Optional UDFs run through an allowlisted, versioned sandbox with deterministic limits and no ambient storage credentials.
- **SEC-04.** Executor capabilities MUST be limited to selected objects and authorized projections. An object-store capability restricts objects, not columns within an object. Strong field isolation therefore requires trusted workers that enforce projection before user-controlled execution or physical separation of differently classified fields and payloads. Test direct object access, plan tampering, ticket replay and cross-principal cache reuse.
- **OPS-01.** Monitor accepted/rejected/quarantined events, durability mode, lag by source, earliest retained position, raw cutoff, watermark, `reconciled_cut`, late repairs, repair-owned keys and oldest dirty key, checkpoint age, state bytes, identity-directory debt and lookup levels, release-root depth, retry-token population, manifest size, compaction debt, index coverage, cache efficiency, query latency and unit cost. Publish per-job bytes scanned and quota debits, cache hits/misses, checkpoint duration, live export throughput and tenant/workload cost under Part II §10.1. Limit label cardinality. Alert before consumer lag reaches the retention floor.
- **OPS-02.** All advertised production profiles MUST preserve acknowledged data under a single process or single node loss, including its local disk, and tolerate writer failover without manual data edits. Test missing quorum, partial object writes, unavailable KMS/catalog and failback. Document distinct correlated-power, zone and region loss guarantees. A region-wide zero RPO is not inherited from this single-node gate.
- **OPS-03.** Publish and drill component restore order, backup interval, RPO/RTO by fault scope and tenant retention rules. Proposed qualification thresholds are service resumption within 5 minutes for a single failed worker and region failover RPO ≤15 minutes/RTO ≤4 hours for installations purchasing the DR profile. Measure catch-up to zero backlog separately and apply current suppressions before reopening reads.
- **OPS-04.** A blocked raw writer must cause protected retention, durable overflow or upstream admission control. A valid accepted receipt must never age out solely because an outage exceeded log retention. Late or revoked data must never be reintroduced by fallback, reindexing or restore.
- **OPS-05.** Define rolling-upgrade and rollback contracts for catalog schemas, gateways, workers, Lance format/feature flags, Flight/RPC interfaces, UDF bundles and streaming checkpoints. Mixed supported versions MUST preserve release and output-arbitration invariants. Jobs started under an old version MUST complete, cancel safely or migrate by an explicit plan; an incompatible checkpoint MUST NOT be restored into a changed operator.

### 5. Capacity and service-level acceptance

**SCALE-01–03.** Use decimal units. 1 PB = 10¹⁵ bytes. For qualification count accepted canonical event bodies/envelopes at the documented uncompressed serialization boundary once, plus the original lengths of distinct governed blob objects referenced by those events within the declared retention scope. Remove blob-body bytes from inline accounting when externalized. Exclude transport retries, derived features, indexes, extra versions, replicas and repeated references. Report event-only, blob-only and combined totals; fix the corpus mix before the test. Also report dedupe ambiguity, physical copies, storage by tier, metadata and backfill peak space. A blob-heavy PB run cannot replace the metadata-rate and trace tests.

At the proposed 100,000 events/s and a hypothetical mean of 2,000 metadata bytes, ingestion is 200 MB/s or 17.28 TB/day before blobs. That fills 1 PB in about 58 days and 5 PB in about 289 days. If 0.5% of events additionally contain one distinct 1 MB blob, blobs add 43.2 TB/day. Total logical growth becomes 60.48 TB/day. Measure actual distributions, compression and retention per class before procurement. Use the per-event mix and concurrent-stream model in Part II §5.1 for voice and video deployments.

| Gate | Proposed measurement definition | Target or evidence required |
|---|---|---|
| Ingestion | Sustained metadata throughput, concurrent blobs, active streams/queries and compaction, retries accounted separately. | 100k logical events/s sustained for 24h; proposed 2× for 15 min. No acknowledged loss; recovery rate must exceed ingress and drain burst debt within the agreed window. |
| Raw visibility | Successful acknowledgement to a committed SQL read that contains its raw receipt. | P95 ≤60 s. Report P99, errors and oldest outstanding receipt. |
| Continuous freshness | Ingest acknowledgement to queryable **committed early/updating** output for a configured early/updating result. Also report subscription visibility, checkpoint period, and window-end-to-closed-result delay. | P95 ≤10 s for designated live metrics. A preliminary push alone cannot pass the SQL visibility gate. For final-only queries set a separate close SLO; late reconciliation has a separate lag metric. |
| Repair correctness and lag | Late-event acknowledgement to an authoritative visible repair; include new fast-path events racing with repair, downstream invalidation and verified handback. Report `reconciled_cut` separately from watermark and source cut. | Proposed P95 ≤15 minutes for the specified bounded late-event workload. Zero stale fast overwrites, zero omitted post-repair events and exact batch parity after reconciliation. Report repair-owned keys and oldest dirty-key age. |
| Trace and search | Latest 50 traces, first 100 events/1 MiB projected replay page, top 20 indexed matches. Metadata-only page. Fixed tenant ACL and time range. | Minimum CORE capacity targets: latest-hot P95 ≤2 s, first-page P95 ≤2 s, indexed search P95 ≤5 s. The competitive profile additionally requires the matched workloads and tighter targets in Part V. Report cold and warm results separately, size buckets and excluded blob fetch time. The CORE indexed cell is the status-equality fixture below. Phrase and deep-literal tests use the OBSERVABILITY profile. |
| Availability | Successful eligible ingest/trace/SQL requests per endpoint per rolling 30 days. Timeouts and server overload within contracted quotas are failures. Fault drills supplement the measured month. | ≥99.9% per core endpoint. Report error budget and the independent freshness SLO. |
| Metadata and cost | Scale unrelated history 10× while keeping matching trace size/selectivity fixed. Record GET/HEAD/LIST, files opened, planning memory/latency, identity probes, release-root depth, token/catalog populations, scans and cost. Populate metadata to the declared retention horizon, not only to the data volume needed for a short run. | Proposed point-lookup gate ≤2× P95 metadata requests and ≤2× planning P95; no full-history listing. Bound identity lookup levels and hot-domain contention. Batch goals expressed per scanned TB at stated concurrency. Set absolute budgets before qualification. |
| 1 PB and 5 PB | 1 PB actual retained representative canonical data under mixed load; cold and warm runs, recovery and deletes, not fabricated manifest entries. | 1 PB production gate requires measurement. For 5 PB report either a measured run or a labelled model calibrated at multiple sizes, with shard saturation, cost, uncertainty and first expected bottleneck. A model qualifies the expansion plan only. |

Suggested common workload for comparing candidates is 100 active tenants, busiest tenant receiving 25% of ingress, 64 concurrent interactive clients, four large background scans and eight continuous jobs; vary hot-key skew separately. Include thousands of spans per trace, multi-day continuations, >1 MB payloads, missing keys, multilingual text and delayed feedback. Freeze the exact seed, distributions, dataset hashes, hardware, software, cache state and cost schedule before running. Publish per-tenant tails and rejected workloads alongside aggregate results. Extend AgentLogsBench for storage workloads. Reserve TRAIL for held-out diagnostic quality evaluation. [AgentLogsBench](https://github.com/velodb/agentlogsbench) · [TRAIL](https://github.com/patronus-ai/trail-benchmark)

**CORE indexed-search acceptance workload.** Use the versioned `trajectory.runs` projection across the Part I mixed-load corpus. Within one authorized project and a fixed 24-hour UTC start-time interval, retrieve the first 20 runs with `status = 'error'`. Use the [Q03 total order](#newest-first-execution-for-run-search) and return only run ID and start time in the timed query. Seed 1% matching rows in the primary cell, with separate 0-hit, 0.1% and 10% diagnostics, explicit ordering ties and a restricted reader. Publish actual per-project eligible row counts and selectivities. Use the same seed, access policy, indexed coverage and cache treatment on each rerun. In a separate correctness pass, project the full scoped identities and compare their order with an exhaustive authorized scan at the same release. Include the rank-20 collision from the [query acceptance scenarios](#query-acceptance-scenarios). Measure the narrow projection from client request to last byte of the first page. Require P95 ≤5 s on the preregistered 1% cell under the Part I mixed load, with warm and cold results reported separately and the cache state of each passing claim disclosed. Verify an exact coverage fallback under concurrent repair. OBSERVABILITY separately qualifies phrase search, deep literal search and scoped witnesses under Parts III–V.

#### Freshness ladder by profile

v0.11 stated three freshness figures without binding them to a delivery mechanism: raw visibility P95 ≤60 s and committed early/updating output P95 ≤10 s in the table above, and ACK→other-client committed run P95 ≤2 s with ACK→indexed lexical hit P95 ≤3 s in Part V §2. CORE serves committed reads only from sealed or materialized releases, so the Part V figures cannot be inherited from the CORE gate. Each advertised freshness tier MUST name the profile and mechanism that delivers it, and a deployment MUST publish the tier it has qualified in `information_schema.trajectory_capabilities`.

| Tier | Committed-read mechanism | Proposed gate | Cost and qualification |
|---|---|---|---|
| F0 · CORE baseline | One sealed release per dependency domain on the ordinary publication cadence | ACK→committed raw read P95 ≤60 s; designated live metrics P95 ≤10 s | The minimum CORE contract. G1/G2. |
| F1 · CORE fresh seal | Small temporary sealed segments published per active domain on a bounded cadence and compacted later (Part II §5, hot input and cold layout) | Candidate ACK→committed run P95 ≤5 s, to be calibrated at G1 | One publication transaction per active domain per cadence interval. At a 1 s cadence, 1,000 simultaneously active domains add about 1,000 catalog commits/s before receipts; that load must fit the write budget in Part II §8.1. Small-segment debt must drain under the Part I mixed load. G1/G3. |
| F2 · `LIVE_MEMWAL` | Committed reads of active generations under `ReceiptCut/v2` | ACK→committed run P95 ≤2 s; ACK→indexed lexical hit P95 ≤3 s for configured live fields | Per-operator qualification in Part IV §1. Sealed fallback returns F0 or F1 when a proof is unavailable. G1/G3 fixtures, then the Part V §2 comparison. |
| Preliminary | `PRELIMINARY_STREAM` delivery | Reported separately | Non-authoritative. It cannot satisfy F0–F2. |

The competitive freshness gate in Part V §2 applies only to a deployment that has qualified F2, or that demonstrates the same figures on F1 with a measured catalog and compaction budget. A CORE-only deployment publishes its F0 or F1 results and discloses the competitive freshness cell as outside its profile, neither passed nor failed. The cadence arithmetic is illustrative: freeze the active-domain distribution and cadence at G0 and measure them at G5.

**Acceptance · Storage and query, G1/G3.** For each advertised tier, measure ACK→committed read from a second client at the Part I mixed load. Record cadence, active-domain count, catalog commit rate, small-segment backlog and drain time with the result. Stop publication for one domain and verify that other domains keep their tier. A tier that passes only while compaction falls behind does not qualify.

#### Starting layout for the 1 PB gate

The capacity owner freezes a machine-readable starting-state manifest before the 24-hour mixed-load trial. At 1 TB and 100 TB, ingest the representative workload through the admission API and collect per-cohort distributions during normal service, including busy tenants and maintenance falling behind. Use the calibration runs to choose bins, normalized rates, target ranges and permitted deviations for 1 PB. Sign these choices before constructing or inspecting the production-scale candidate. Report changes to the calibration assumptions as a new trial revision.

| Manifest group | Record at load completion and immediately before the timed run |
|---|---|
| Data and provenance | Dataset generator, seed, workload mix, tenancy/skew, event ages, logical byte census from §5, organic/preloaded fractions by bytes and events, and construction history. Count each distinct in-scope blob once in the canonical census. Report physical copies separately. |
| Table and journal layout | Per-partition fragment and SSTable counts and size histograms, small-file fraction, hot MemTable rows/bytes, retained WAL bytes/age, SSTable and sealed-base bytes. Report each tier's unit and denominator. Account for duplicate physical copies across tiers and record zero with a reason for an absent tier. |
| Search and history | Per-index field and generation coverage, missing fragments, build/remap lag, event revision depths, correction ages, tombstone counts, suppression/deletion overlay ages and retained table versions. |
| Control plane | Populations and age distributions of release roots, producer tokens, identity keys, output-arbitration records, recovery floors and active reader/export/hold pins. Include long-lived pins and hot-domain contention. |
| Maintenance | Compaction and index backlog in bytes and estimated drain time, current/peak staging bytes, spill, temporary files and free headroom. Include cohorts with fresh and overdue maintenance at the observed frequencies. |

Bulk loading may supply historical partitions. Replay the calibrated arrival, correction, delete, pin, partial-index and maintenance histories and retain their provenance. Compare the observed start state with every frozen range. A failed range blocks the clock until the layout is corrected and measured again. Save both manifests and the comparison with the run ID. Only a passing start state, the physical 1 PB logical census and the full timed mixed workload can support G5.

#### Release evidence and owners

| Gate | Accountable team | Evidence bundle |
|---|---|---|
| Ingress and publication | Storage/runtime | Producer truth set, receipts, failure-domain configuration, crash/retry outcomes, reference integrity and retention-floor drill. |
| Stream and trace correctness | Processing/query | Differential results against pinned batch input, window correction and trace fixtures, supported SQL catalog, cold/warm latencies, state and query bounds. |
| Learning, isolation and deletion | ML/platform governance | ATIF and token-alignment fixtures, deterministic dataset checksums, split leakage checks, hold/erasure outcomes and restore evidence. |
| 1 PB production / 5 PB expansion | Infrastructure and service owner | Reproducible workload, version pins, rate/byte census, capacity and cost curves, availability interval, DR drill and independently reviewed extrapolation. |

### 6. Detailed JSON, migration and replica controls

The following stable IDs retain the granular obligations carried from v0.3 through v0.4, with v0.5 clarifications. JSON losslessness refers to permitted source evidence at its recorded capture boundary. Published dataset immutability means that an identity cannot silently change membership; revocation can make it unavailable. DWS requirements apply only to a proposed DWS deployment.

#### 6.1 JSON controls

##### JSON-01 — Lossless canonical representation

The platform **MUST** preserve heterogeneous JSON without discarding unknown fields. Canonical JSONB or an equivalent binary JSON representation is required for dynamic payloads; raw JSON text alone is not sufficient as the only optimized representation.

##### JSON-02 — Typed canonical envelope

Stable identifiers, timestamps, tenancy, trace topology, status, model/tool names, token counts, cost, latency, schema fingerprints, and security classifications **MUST** remain promoted typed columns rather than being available only inside JSON.

##### JSON-03 — Payload separation

Large prompts, completions, tool outputs, media, logs, and artifacts **MUST** support late materialization through separate blob/payload storage and governed references. Canonical JSON must not force analytical scans to read multi-megabyte payload bodies.

##### JSON-04 — Deterministic JSON semantics

The platform **MUST** define JSONPath dialect, typed extraction, numeric precision, missing-field behavior, null handling, array indexing, key ordering, Unicode normalization, duplicate-key handling, and conversion-error semantics. The portable result contract MUST distinguish at least `valid`, `absent`, `json_null`, `type_error`, `duplicate_key_ambiguous`, `numeric_overflow` and `invalid_encoding`; SQL mapping of non-value states MUST be explicit. Results must not vary silently across execution engines.

##### JSON-05 — SQL JSON functions

The SQL interface **MUST** expose supported JSON functions for filtering and extraction, including typed getters, path extraction, existence checks, and array operations where available. Unsupported projection or advanced JSONPath behavior must fail explicitly or use a documented fallback.

##### JSON-06 — Query/index compatibility

The planner **MUST** use a JSON-path index only when the expression, path literal, target type, coercion, validity behavior and index semantics match. Segment coverage alone is insufficient: ambiguous, overflowing or otherwise non-value states require exact residual evaluation or a declared error. A strict platform function MUST NOT be rewritten to a coercing engine function merely because their names or return types appear compatible. `EXPLAIN` must show whether a path index, full scan, promoted column, residual validity check or fallback execution was selected.

##### JSON-07 — Selective scalar indexes

The platform **MUST** support versioned scalar indexes on selected JSON paths. Index metadata MUST declare its extraction version and validity-class coverage. Index choice must consider equality/range patterns, cardinality, null/missing/error ratios, value skew, update cost, storage overhead, and object-store request amplification.

##### JSON-08 — Full-text search

The observability profile **MUST** support indexed search over selected authorized JSON documents and payload projections, with exact verification or explicit budget/freshness outcomes as specified in Part III. Index configuration must specify tokenizer/language behavior, case folding, stemming, stop words, phrase positions, included paths, and retention.

##### JSON-09 — Typed-path promotion

The platform **MUST** support explicit, versioned promotion of JSON paths into derived typed columns without rewriting the raw JSON. Promotion definitions must include path, target type, extraction expression, UDF version, missing/error policy, source-table version, and backfill version.

##### JSON-10 — Promotion governance

Promotion decisions **SHOULD** use measured query frequency, scanned bytes, latency, selectivity, and storage cost. A promoted path must not change the meaning of the original JSON field, and its lineage must remain queryable.

##### JSON-11 — No uncontrolled automatic shredding

The initial release **MUST NOT** automatically shred arbitrary JSON paths based solely on small local samples. Any future automatic advisor must use representative global workload statistics, expose recommendations and costs, and require an auditable activation policy.

##### JSON-12 — Type-conflict handling

If one JSON path contains incompatible types across records, extraction **MUST** apply a declared policy: nullable typed result, union/error classification, quarantine, or separate promoted fields. Silent coercion that changes meaning is prohibited.

##### JSON-13 — Index lifecycle

JSON indexes **MUST** be derived, rebuildable, versioned, and removable without modifying canonical JSON. Rebuilds must use shadow indexes and atomic activation where concurrent queries require continuity.

##### JSON-14 — Security propagation

JSON path-level security and privacy classifications **MUST** apply to promoted columns, indexes, caches, replicas, search results, and exports. An index or derived column must not bypass source-document access controls.

##### JSON-15 — Schema evolution interaction

Adding, renaming, removing, or changing the meaning of a JSON path **MUST** follow the schema-evolution protocol. Old JSON documents remain interpretable using their writer schema; new promoted columns create new table/dataset versions after backfill.

##### JSON-16 — Replica publication

Publication to DWS, ClickHouse, or other analytical replicas **MUST** define whether JSON is transported as JSON text, native JSON, binary JSON where supported, extracted columns, or object references. Cross-engine type and null semantics must be validated.

##### JSON-17 — Training export

ATIF and model-learning exports **MUST** preserve required structured tool calls, observations, context, and extension fields. Promoted columns are optimization artifacts and must not become the only copy of source JSON required for replay or training.

##### JSON-18 — Cost observability

The platform **MUST** expose JSON storage bytes, index bytes/build time, promoted-column bytes/backfill cost, scan bytes, conversion failures, and query latency by workload and tenant.

##### JSON-19 — Benchmark corpus

JSON acceptance tests **MUST** include text-heavy documents, repetitive short-key metadata, deeply nested objects, arrays, sparse paths, conflicting types, multilingual text, large documents, and high-cardinality tenant/path distributions.

##### JSON-20 — Variant contingency

Native Variant **MAY** be introduced later behind a replaceable encoding abstraction. Adoption must be based on end-to-end compression, scan, index, compaction, interoperability, and migration benchmarks; it must not invalidate canonical JSON exports or snapshot reproducibility.

#### 6.2 Schema evolution controls

##### Scope and identities

Schema evolution covers source events, canonical logical/physical schemas, streaming input/output and operator state, public SQL contracts, indexes, replicas, ATIF exports, features, and training datasets. Every artifact **MUST** carry applicable identifiers:

```text
schema_id
schema_version
schema_fingerprint
field_id
table_snapshot_version
pipeline_version
state_schema_version
transformation_version
udf_version
dataset_version
```

`schema_version` defines structure and meaning; `table_snapshot_version` identifies committed data. Field identity **MUST** use stable field IDs; names are aliases rather than permanent identities.

##### Compatibility model

The registry **MUST** classify changes independently for raw ingestion, canonical reads/writes, continuous pipelines, public SQL, replicas, and exports:

- **Backward compatible:** a new reader can correctly consume data from supported older writers.
- **Forward compatible:** an older reader can correctly consume data from a new writer.
- **Fully compatible:** both properties hold.
- **Breaking:** at least one supported reader/writer combination cannot preserve the contract.

A storage-compatible change may still break a public SQL or training contract.

| Change | Required treatment |
|---|---|
| Add optional/nullable field | Compatible if old readers ignore or preserve unknown fields and new readers define missing-value behavior. |
| Add required field with default | Conditional; default semantics must be valid wherever applied, without silently rewriting history. |
| Add required field without default | Breaking; requires a new major contract and migration/backfill. |
| Remove field | Breaking for remaining consumers; deprecate, measure usage, then retire. |
| Rename field | Compatible only with stable field ID and alias support. |
| Reuse a deleted field name for another meaning | Prohibited. |
| Integer widening | Conditional on range and client compatibility; prove old consumers cannot overflow. |
| Type narrowing | Breaking. |
| General type conversion | Prefer a new field, dual-write, backfill, validation, and alias cutover. |
| Relax nullability | Old consumers may reject new nulls; assess forward compatibility explicitly. |
| Tighten nullability | Requires historical null validation/backfill before enforcement. |
| Add enum value | Compatible only with defined unknown-value behavior in old consumers. |
| Change units, timezone, precision, or field meaning | Prohibited under the same field identity; create a new field or major version. |
| Change default value | Applies to new writes only unless a versioned backfill is explicitly requested. |
| Change generated expression or UDF | New transformation version and derived-data rebuild, not merely metadata evolution. |
| Change partition/distribution key | Physical migration; logical compatibility may remain unchanged. |
| Change PII/security classification | Immediately enforceable policy migration, independent of data compatibility. |
| Promote JSON path to typed column | New derived-column contract with stable path identity, extraction version, type policy, and versioned backfill. |

##### Registry and governance

- **SCH-01:** The registry **MUST** store immutable schema versions and canonical fingerprints.
- **SCH-02:** Schemas **MUST** include field IDs, types, nullability, defaults, nested structure, semantics, units, security classification, and ownership.
- **SCH-03:** Registration **MUST** run automated compatibility and lint checks before approval.
- **SCH-04:** Every schema **MUST** have an owner, lifecycle state, and deprecation policy.
- **SCH-05:** Production schemas **MUST NOT** be mutated in place; corrections create new versions.
- **SCH-06:** Major/minor/patch versions **MUST** represent breaking/compatible/documentation-level changes respectively.
- **SCH-07:** The registry **MUST** maintain dependencies among sources, pipelines, tables, indexes, views, replicas, and datasets.
- **SCH-08:** Destructive changes **MUST** require dependency analysis and explicit approval.
- **SCH-09:** Compatibility tests **MUST** cover actual old/new readers and writers, not only schema syntax.
- **SCH-10:** Registry failure **MUST NOT** cause ingestion to guess a schema or silently discard data.

##### Ingestion

- **SCH-11:** Each event or decodable batch **MUST** identify its writer schema and fingerprint.
- **SCH-12:** Decoding **MUST** use the writer schema before projection into the selected reader schema.
- **SCH-13:** Unknown fields **MUST** be preserved in raw payload/attributes or routed to quarantine; silent dropping is prohibited.
- **SCH-14:** Missing required fields, invalid types, and incompatible values **MUST** produce structured validation errors and quarantine records.
- **SCH-15:** A poison record **MUST NOT** indefinitely block its partition.
- **SCH-16:** Schema caches **MUST** be keyed by fingerprint and support explicit invalidation.
- **SCH-17:** Breaking source versions **MUST** use separate topics, explicit multiplexing, or another unambiguous routing mechanism.
- **SCH-18:** Late events **MUST** be processed using their original writer schema rather than reinterpreted using the newest schema.
- **SCH-19:** Idempotency keys and event identity **MUST NOT** change merely because a compatible schema version changes.
- **SCH-20:** Raw canonical preservation **MUST** remain independent of whether the current streaming pipeline accepts the event.

Pin and test reader-schema cache invalidation, required fields and convention revisions for each deployed connector. Store a mapping fingerprint for transports without a producer-supplied schema fingerprint.

##### Canonical storage

- **SCH-21:** Raw historical events **MUST NOT** be rewritten merely to resemble the newest schema.
- **SCH-22:** Normalized projections **MUST** record source and transformation versions.
- **SCH-23:** Nullable-column addition **SHOULD** be online and avoid rewriting existing data.
- **SCH-24:** Backfills **MUST** be idempotent, resumable, throttled, and committed as new table versions.
- **SCH-25:** Published snapshots **MUST NOT** change after backfill; a new snapshot/version is required.
- **SCH-26:** Schema-changing commits **MUST** use compare-and-swap or equivalent optimistic coordination.
- **SCH-27:** On commit conflict, the writer **MUST** reload the schema, revalidate compatibility, and retry safely.
- **SCH-28:** A migration coordinator **MUST** serialize conflicting schema operations per table without requiring a global ingestion stop.
- **SCH-29:** Type changes **MUST** include range, null, precision, and invalid-value validation.
- **SCH-30:** Multi-table changes **MUST NOT** assume atomic commits across tables; a dataset manifest must bind all resulting versions.

The implementation must explicitly handle Lance's documented potential conflicts between schema changes and concurrent appends; no claim of unrestricted online DDL is permitted without validation.

##### Streaming pipelines

- **SCH-31:** A continuous query **MUST** bind its input reader schema, output schema, SQL definition, UDF versions, state-schema version and portable semantic bundle. Alternate fast, bounded and repair executors MUST pass the same semantic fixtures before sharing a public output contract.
- **SCH-32:** Output-schema changes **MUST** be compatibility checked against downstream consumers.
- **SCH-33:** Operator-state compatibility **MUST** be assessed separately from input/output compatibility.
- **SCH-34:** An updated pipeline **MUST NOT** reuse old state unless the engine explicitly supports that state migration.
- **SCH-35:** Unsafe changes **MUST** launch a new pipeline version rather than mutate state in place.
- **SCH-36:** New pipeline versions **MUST** use deterministic output batch IDs to prevent duplicate publication.
- **SCH-37:** Dual-running pipelines **MUST** be compared using row counts, aggregates, null rates, invariants, and representative samples.
- **SCH-38:** Cutover **MUST** record source offsets/watermarks, output-ownership generations and repair epochs, then atomically switch the public output alias. Old owners MUST be fenced; unresolved repair-owned keys MUST remain authoritative across the cutover.
- **SCH-39:** Rollback **MUST** define handling of events written by the new version; rollback must not discard or double-publish them.
- **SCH-40:** Late events **MUST** follow the declared watermark/reconciliation policy regardless of pipeline version.

##### SQL catalog and public contracts

- **SCH-41:** Public tables and views **MUST** have explicit contract versions and deprecation states.
- **SCH-42:** Continuous queries and exports **MUST** use explicit column lists; production `SELECT *` definitions are prohibited.
- **SCH-43:** Ad-hoc `SELECT *` resolves against the query's selected snapshot and returns that schema fingerprint.
- **SCH-44:** Prepared statements and cached plans **MUST** be invalidated or revalidated after relevant schema changes.
- **SCH-45:** Type coercion **MUST NOT** silently change meaning, precision, units, or null behavior.
- **SCH-46:** Catalog alias switches **MUST** be atomic and auditable.
- **SCH-47:** Transitive destructive operations such as `CASCADE DROP` **MUST NOT** execute automatically in production.
- **SCH-48:** Deprecation **MUST** include consumer discovery, usage telemetry, notification, and a retirement deadline.
- **SCH-49:** The SQL Gateway **MUST** reject queries whose required schema version is unavailable instead of executing against an arbitrary newer schema.

##### Indexes and derived replicas

- **SCH-50:** Indexes **MUST** reference stable field IDs and record source schema/table versions.
- **SCH-51:** Type, tokenizer, embedding-model, JSON extraction, or generated-expression changes **MUST** trigger the appropriate index rebuild.
- **SCH-52:** Rebuilds **MUST** use shadow indexes, catch-up processing, validation, and atomic activation.
- **SCH-53:** Old and new indexes **MUST** remain distinguishable during migration; queries must not mix incompatible generations.
- **SCH-54:** DWS and other replicas **MUST** use explicit source-to-target field mappings rather than uncontrolled automatic DDL propagation.
- **SCH-55:** Every replica batch **MUST** record source table version, schema fingerprint, transformation version, and publication checkpoint.
- **SCH-56:** Replica lag or incompatible schema **MUST** be visible to the SQL Gateway and affect routing decisions.
- **SCH-57:** Breaking replica changes **MUST** use shadow tables or dual layouts where DDL availability cannot be guaranteed.
- **SCH-58:** Replicas **MUST** be rebuildable entirely from canonical inputs without manual field repair.

##### Training and feature contracts

- **SCH-59:** Published training datasets **MUST** be immutable.
- **SCH-60:** Feature additions or backfills **MUST** create a new dataset version.
- **SCH-61:** Feature definitions **MUST** record source fields, transformation code, model/tokenizer/evaluator versions, and valid-time semantics.
- **SCH-62:** Training and serving schemas **MUST** be checked for feature-order, type, unit, null, and timezone mismatches.
- **SCH-63:** Token IDs, logprobs, action masks, and completion lengths **MUST** be revalidated after tokenizer or representation changes.
- **SCH-64:** Changing an evaluator or reward definition **MUST** create a new label version rather than overwrite historical labels.
- **SCH-65:** ATIF exports **MUST** map explicitly between canonical schema versions and ATIF versions.
- **SCH-66:** Training manifests **MUST** include every input table/schema version and export transformation version.
- **SCH-67:** Schema evolution **MUST NOT** silently change row membership in an existing training snapshot.

##### Privacy, retention, and deletion

- **SCH-68:** Security-classification changes **MUST** take effect independently of backfill completion.
- **SCH-69:** Dropping a column or schema version **MUST NOT** be treated as privacy deletion.
- **SCH-70:** Privacy deletion **MUST** cover canonical versions, identity/deduplication artifacts, repair and checkpoint state, replicas, indexes, caches, derived tables, and future exports. Any permitted suppression token or post-erasure dedupe disposition MUST follow EVT-05 and MUST NOT silently retain prohibited identity material.
- **SCH-71:** Legal holds **MUST** override retirement and deletion workflows where applicable.
- **SCH-72:** Schema retirement **MUST** be blocked while legal, recovery, or snapshot-lineage requirements still depend on it.
- **SCH-73:** Old schemas required to interpret retained snapshots **MUST** remain readable after public deprecation.

##### Migration protocol

Every non-trivial migration **MUST** have a persistent plan with an idempotent state machine:

```text
PROPOSED
  → VALIDATED
  → APPROVED
  → PREPARED
  → DUAL_RUNNING       (when required)
  → BACKFILLING        (when required)
  → VERIFYING
  → ACTIVE
  → DEPRECATED
  → RETIRED

Alternative terminal states:
FAILED / ROLLED_BACK / CANCELLED
```

Compatible changes may skip stages only with an explicit reason. Each plan **MUST** contain source/target fingerprints, compatibility classification, affected dependencies, backfill transformation, dual-read/write requirements, validation queries and thresholds, resource budgets, cutover/rollback procedures, source position vectors and event-time watermarks, and audit approvals.

Safe breaking-change workflow:

```text
Introduce new field/table/pipeline version
                ↓
Deploy compatible readers and writers
                ↓
Dual-write or independently backfill
                ↓
Validate historical and live results
                ↓
Build and validate new indexes/replicas
                ↓
Atomically switch catalog alias
                ↓
Observe rollback window
                ↓
Deprecate old contract
                ↓
Retire only after dependency clearance
```

##### Schema-evolution acceptance tests

The implementation **MUST** pass:

1. Every supported old/new reader and writer combination.
2. Late, duplicated, reordered, malformed, and unknown-field events.
3. Unknown nested fields, enum values, JSON type conflicts, and path changes.
4. Nullability, numeric range, precision, timezone, and type-boundary cases.
5. Writer crashes before and after canonical commits.
6. Schema-change races with active appends and compaction.
7. Streaming upgrades with and without compatible operator state.
8. Rollback during dual-run, backfill, verification, and cutover.
9. Index rebuilding while queries continue.
10. Analytical-replica DDL/publication interruption and shadow-table cutover.
11. SQL prepared-plan and metadata-cache invalidation.
12. Training-snapshot checksum reproducibility after later schema changes.
13. Privacy deletion across all derived artifacts, including identity and repair state.
14. Complete recovery of registry and migration state from backups.
15. Fast/repair ownership and repair-epoch preservation during pipeline cutover, rollback and mixed-version rolling upgrades.

#### 6.3 Conditional DWS controls

- **DWS-01 — Version pinning:** record exact DWS version, deployment type, storage architecture, table engines, and region. Do not extrapolate results across deployment types.
- **DWS-02 — Representative data:** test realistic nesting, multilingual text, large fields, tenant skew, late events, long traces, and high-cardinality dimensions.
- **DWS-03 — Query suite:** run AgentLogsBench-derived queries plus trace replay, descendants, latest-N traces, delayed feedback, JSON-path filters, and feature joins.
- **DWS-04 — Concurrent load:** measure publication, interactive queries, large scans, updates, index builds, and maintenance concurrently.
- **DWS-05 — Cold-cache execution:** benchmark OBS-backed tables with cold caches separately from warm-cache results.
- **DWS-06 — Publication recovery:** terminate publication workers and DWS connections during batches; replay must not lose or duplicate canonical rows.
- **DWS-07 — Schema migration:** measure availability during column addition, type migration, JSON promotion, index creation, and shadow-table cutover.
- **DWS-08 — Resource isolation:** demonstrate that large scans cannot starve operational queries and that workload quotas are enforceable.
- **DWS-09 — Security:** verify tenant predicates, row/column permissions, encryption, audit records, and export authorization through the SQL Gateway.
- **DWS-10 — Export and exit:** demonstrate bulk export and complete rebuilding of DWS tables from Lance without manual repair.
- **DWS-11 — Freshness:** proposed target is P95 canonical-to-DWS publication latency ≤10 seconds for selected live tables.
- **DWS-12 — Economic advantage:** adopt only against predetermined criteria—for example, at least 2× improvement on target interactive queries or at least 30% lower cost at equivalent SLOs, including replicas and operations.

DWS publication consumes committed releases. Rebuilding the replica, enforcing deletion and routing a pinned query are mandatory tests if enabled. Huawei documents a Kafka/DLI/Flink route for loading DWS. That route is external infrastructure in this design. [Huawei DWS ingestion](https://support.huaweicloud.com/intl/en-us/migration-dws/dws_15_0113.html)

## Part II — Rust system design

System guarantees below are design and acceptance contracts. The stack has not been built or load-tested as part of this review.

### 1. Architecture decision

Use one **object-durable partitioned receipt journal** for acceptance (segment journal in the MVP, deployment selection at G0), **Lance** for versioned analytical storage and **Arrow/DataFusion** for historical SQL and deterministic repairs. Expose one catalog through a Rust **Flight SQL** gateway and trace API. Define continuous SQL once through a versioned semantic bundle. In the initial production profile, compute committed bounded results with deterministic batch-aligned workers and repair output through explicit per-key arbitration. Defer the optional Arroyo implementation. If a later deployment qualifies it, run it in shadow first and require the G2 crash and parity matrix before assigning it committed output. Start with Lance's supported scalar, JSON-path and text indexes. Qualify **Ballista** only when a single query needs multiple executors. Build the receipt, identity, publication, arbitration, trace and dataset contracts once and share them across engines.

In the segment-journal fallback, an encrypted batch object plus a transactional catalog entry identifies each accepted batch. The Lance-first implementation stores receipts in the MemWAL-backed table and registers durable ranges using Part IV §1. Admission qualification requires that a successfully acknowledged batch survive the supported node failure even if every stream processor is stopped. It also supplies a replay position that survives replacement of a broker. The initial profile uses HA PostgreSQL for batch, release, identity-lifecycle and arbitration metadata; each catalog transaction amortizes over many events and commits only within its declared domain. The journal is bounded by raw publication and recovery policy. The long-lived analytical source of truth is the published canonical release and its governed evidence. Do not keep a second permanent raw copy by default.

#### Components and responsibilities

Agent Trace defines what a trace means, who may read it and when a consistent version becomes visible. Lance owns the versioned analytical tables, every physical index over trace data, and compaction of those tables and indexes. The components below describe responsibilities. Several can run in one process.

| Component | Owner | Responsibility and handoff |
|---|---|---|
| Ingest and adapters | Agent Trace | Authenticate the producer, apply capture policy, validate native or OTLP batches and submit accepted data to the journal. Return the durable receipt to the producer. |
| Receipt journal | Agent Trace | Durably record each accepted batch and its dependencies. Associate its retry token and digest with a stable receipt and an ordered position within its partition. Supply replayable ranges to the writer. |
| Projection writer | Agent Trace | Read a journal range, resolve event identities and revisions, and write receipts, events, runs and trace edges to Lance. Submit staged table versions and their input positions for publication. |
| Continuous processing and repair | Agent Trace | Maintain derived results such as five-minute error counts. When an event arrives late or changes, retract its old contribution, recompute affected results and publish the corrected version with its input positions. |
| Table storage | Lance | Store logical rows in versioned columnar datasets on object storage. Return exact table versions to the writer and expose scans of those versions to readers. Rows can refer to large, separately governed payloads. |
| Object and payload storage | Storage infrastructure | Persist the bytes of journal segments, Lance files and governed payloads. Agent Trace records authorized payload references and checksums. Lance manages the layout of its dataset files. |
| Indexing | Lance | Build, maintain and use the physical indexes selected for trace lookups, ordered reads, scalar predicates, JSON, text and vector search. Track which rows and fragments an index covers at each version. Expose coverage and available scan paths to the query planner. |
| Compaction and physical cleanup | Lance | Rewrite fragments, remap or rebuild affected indexes and return a consistent table version with the same logical rows. Reclaim obsolete table and index files when release pins and retention rules permit it. |
| Release catalog | Agent Trace | Use PostgreSQL in the reference design to record receipt registrations, writer generations and pins. Atomically publish the exact Lance table versions and journal positions that form one release. Readers obtain dataset versions from the catalog and resolve row locations through Lance. |
| Query and trace serving | Agent Trace | Pin a release, enforce current access policy and define filters, trace traversal, ordering and pagination. Use DataFusion for SQL and Lance for table access. Serve results through Flight SQL and the trace API. |
| Policy, retention and operations | Agent Trace | Define capture, access, erasure and retention rules. Coordinate release pins and recovery floors, schedule maintenance within resource budgets and authorize physical cleanup. |
| Dataset export | Agent Trace | Select eligible records from pinned releases, apply current policy and write a reproducible dataset with its source versions and transformation history. |

A **receipt** means a batch can be recovered and replayed. A **release** makes its projected results visible to committed readers. During compaction, readers that pinned an earlier release keep reading its table versions.

For “latest 20 failed runs,” Agent Trace supplies the authorized scope, pinned versions, failure predicate, stable sort order and limit. Lance supplies indexed access within each dataset. The query layer can use an exact scan and sort when index coverage is incomplete. If meeting the read budget requires a new physical index, that capability belongs in Lance. The same rule applies to trace directories and specialized JSON postings.

#### Deployment profiles

**Rust boundary and capability profiles.** The framework services, durable admission path and analytical processing are Rust. The optional Ray gateway forwards traffic under §4.1. The actor-hosted profile under §4.2 embeds the Rust libraries inside Python actor adapters. In the reuse-first deployment PostgreSQL is an external HA metadata service, also the documented scaled-out choice for Arroyo. Object storage, identity and key management are infrastructure. The bounded worker is reusable by the optional Rust-only deployment in §11, but its object-CAS catalog and removal of external control services have a separate qualification gate. Operational tooling and native transitive dependencies are disclosed in the deployment bill of materials. [Arroyo architecture](https://www.arroyo.dev/docs/architecture/)

| Profile | Added capability | Admission condition |
|---|---|---|
| `CORE` | Direct Rust admission, canonical sealed/materialized Lance reads, bounded committed processing and repair, trace reads, baseline exports and single-node DataFusion. The release manifest includes scalar indexed search, the bounded SQL/join envelope and the runtime usage records in Part II §§7.2 and 10.1. | G0 selects storage, G1–G4 qualify advertised contracts and G5 qualifies the production configuration. |
| `LIVE_MEMWAL` | Committed reads across active MemTables, selected SSTables and base tables for the operators listed in the deployment manifest | Part IV §1 receipt-cut, fencing, schema and remote-reader fixtures. MemWAL journal admission can pass independently. |
| `PRELIMINARY_STREAM` | Authorized WebSocket delivery from registered, normalized changes, ahead of projection publication | Part IV §1 gap, replay, reconciliation and revocation tests. Independent of committed live scans. |
| `VORTEX_EXPORT` | Per-job Vortex representation for named external consumers | Part II §7.1 independent readback and rollback. Parquet is the reference columnar interchange format. |
| `VORTEX_SHADOW` | Disposable hot-run projection for internal paired reads against authoritative Lance | Part II §7.1 equal-cut, delete, fallback and maintenance-cost trial. |
| `RAY_GATEWAY` | External Ray Serve HTTP entry point forwarding to the CORE admission service | Direct/forwarded parity, overload and lost-reply fixtures in §4.1; exclude this service from RUST_ONLY deployments |
| `RAY_ACTORS` | Optional Ray Serve ingress and Ray Core actors hosting Rust admission and projection. Uses the CORE receipt and release contracts. | Two-partition handoff, protocol parity, backlog drain and crash-replay trials in §4.2. Direct ingress remains the default. |
| `OBSERVABILITY` | Scoped run/trace/thread reads, exact lexical search, charts, rules, feedback, shared views where enabled and parity tests | Parts III–V; report disabled features and comparator gaps |
| `MCP` | Optional coding-agent interface to the governed read and ATIF export APIs | Part III §3 native/MCP parity, current permissions and export retry at G4. |
| `FAILURE_GROUPS` | Optional semantic grouping with stable identities, trends and authorized witness runs | Part III §3 labeled quality, stability, policy and cost checks. Usable from the native API independently of MCP. |
| `AI_SEARCH` | Semantic trajectory matching with evidence links | Labeled quality and policy gate in Part V |
| `FAST_ARROYO` | Deferred option for Arroyo-produced preliminary subscriptions and, when explicitly enabled, committed fast bases | Source/sink/checkpoint, controller-loss, state-capacity, arbitration and upgrade gates |
| `DISTRIBUTED_JOIN` | Arbitrary approved cross-shard joins through Ballista | Custom-codec, partition-slicing, shuffle-recovery and single-node equality gates. Test skewed events–feedback–features repartitioning beyond the CORE envelope under §7.2. |
| `RUST_ONLY` | No external non-Rust service processes in the declared deployment | §11 object-CAS/catalog and bounded-worker gates; independent of initial CORE delivery |
| `ACCELERATOR` | Derived analytical results served by ClickHouse, DWS, Arize AX/adb or another qualified backend. Trace index access stays in Lance. | Exact-cut routing, deletion, rebuild/exit and economic/workload gates |

```mermaid
flowchart TD
    A[Agent SDKs and importers] -->|Direct| I[Rust intake]
    A -->|Gateway deployment| Y[Ray Serve]
    Y -->|Forward batch| I
    I --> J[Durable ingress journal]
    J --> R[Raw writer]
    J --> N[Normalizer and identity resolver]
    N --> E[Versioned logical event changes]
    E --> T[Trace assembly]
    E --> S[Native bounded Rust worker]
    E --> L[Late collector and dependency invalidation]
    S --> F[Fast result bases]
    L --> O[Authoritative repair overlays and ownership]
    F --> C[Per-key output arbitration]
    O --> C
    R --> D[Lance tables and indexes]
    E --> D
    T --> D
    C --> D
    B[Maintenance scheduler] -->|Budget and protected versions| K[Lance compaction]
    K -->|Rewritten table and indexes| D
    D -->|Staged table versions| P[Release catalog]
    P -->|Pinned release| Q[SQL and trace reads]
    D -->|Scan pinned versions| Q
    Q --> M[Optional MCP gateway]
    E --> W[Optional preliminary WebSocket]
    P -->|Pinned release| X[Dataset exports]
    D -->|Scan pinned versions| X
```

Every arrow that produces a durable result carries an input position or release. Fast bases and repair overlays may coexist physically, but arbitration exposes exactly one authoritative value per output key and revision. Live subscriptions may leave the streaming service before catalog publication only when marked preliminary and non-authoritative; committed subscriptions follow the same arbitration state as SQL. A trace client never needs to know which engine or physical shard serves a page.

### 2. Existing components and implementation boundaries

| Layer | Reuse and evidence | Framework work and selection gate |
|---|---|---|
| Intake and interchange | Tokio, `tonic`, `prost`, `opentelemetry-proto`, Arrow Rust; implement OTLP receiver semantics from the specification. [OTLP](https://opentelemetry.io/docs/specs/otlp/) · [OTel trace API](https://opentelemetry.io/docs/specs/otel/trace/api/) | Authentication, capture profiles, request boundary preservation, mapping versions and limits. An exporter SDK alone does not provide a durable receiver. |
| Durable input | Qualify an exact Lance MemWAL revision under Part IV §1, with released 14.0.3 as the MVP comparison baseline. The fallback uses an object store with documented multi-failure-domain durability plus HA transactional batch registration. Existing Rust alternative **S2 Lite** documents bucket-backed durable-before-ack behavior and a single-node server. [S2 implementation](https://github.com/s2-streamstore/s2) | An additional S2 trial may qualify an alternative if independent stream placement, exclusive failover, retention protection, batch retry lookup, throughput and tail latency all pass the same tests. Otherwise use the segment protocol in §4. Never open two active Lite instances on a common state prefix without documented and tested fencing. |
| Optional transport | Fluvio is a Rust partitioned log with an Arroyo connector. Its documented default isolation and pre-`fsync` acknowledgements matter. Apache Iggy is another Rust candidate; its project describes clustering as maturing. [Fluvio consistency](https://www.fluvio.io/docs/latest/fluvio/concepts/data-consistency/) · [Arroyo connector](https://www.arroyo.dev/docs/connectors/fluvio/) · [Iggy FAQ](https://iggy.apache.org/docs/faq/faq/) | Omit a broker in the default topology. Add Fluvio for existing deployments or measured fan-out pressure using a journal-backed outbox and idempotent notifications. A log-only replacement must pass the same fault, recovery and safe-retention gates. Require committed producer/consumer mode and tested replica placement for that option. |
| Canonical data | `arrow-array`, `arrow-schema`, `object_store`, `lance`, `lance-datafusion`; stable Lance table snapshots, field/column evolution and indexed reads. [Lance table spec](https://lance.org/format/table/) · [Rust provider](https://lance.org/integrations/datafusion/) | Bounded segments, grouped publication, writer fencing, logical data schema, release catalog, trace locality and GC. Evaluate a Lance Namespace backend's atomic batch operation before implementing equivalent metadata publication there. Prove that source progress and pins participate in the same public commit or keep the release transaction below. [Namespace contract](https://lance.org/format/namespace/operations/models/BatchCommitTablesRequest/) |
| SQL and distribution | `datafusion`, `arrow-flight` with Flight SQL; Ballista scheduler/executor and extension interfaces. [Arrow Flight SQL](https://arrow.apache.org/docs/format/FlightSql.html) · [Rust Flight](https://arrow.apache.org/rust/arrow_flight/) · [Ballista](https://datafusion.apache.org/ballista/user-guide/extending-components.html) | Bind public views to exact versions, implement provider/plan codec, page tickets, policy checks, cost admission and job control. Custom partitioned nodes require correct stage-slice restriction. Distributed support requires multi-host equality with a trusted oracle and forced partition-split tests. |
| Streaming | DataFusion logical SQL validation plus the bounded Rust worker for initial committed results. Arroyo implements SQL windows, checkpoints and connectors and is the optional fast/shadow engine; its documentation describes dropping records behind the watermark. [Arroyo concepts](https://www.arroyo.dev/docs/concepts/) · [Checkpoint architecture](https://www.arroyo.dev/docs/architecture/) | Share one semantic bundle and oracle across executors. Feed logical change batches from journal-derived normalized releases, attach partition/cut metadata and implement durable output arbitration. For Arroyo, build a sink with durable staging and commit/restore hooks; independently repair late data and gate supported SQL/updating outputs by exact engine release. |
| Catalog | Initial profile: HA PostgreSQL serializable transactions, fenced writers, synchronous durable replication for the declared node failure and Rust `sqlx` client. Optional Rust-only profile: `object_store` conditional writes. [PostgreSQL transactions](https://www.postgresql.org/docs/current/transaction-iso.html) · [Synchronous replication](https://www.postgresql.org/docs/current/warm-standby.html) · [Rust conditional writes](https://docs.rs/object_store/latest/object_store/enum.PutMode.html) | Source heads and release roots, pins, policies, schema dependencies, intent/attempt log, identity lifecycle, output ownership, repair jobs and outbox. Scope transactions by dependency domain. Verify promotion policy retains acknowledged commits. Foreign services get no direct write permissions to these tables. |
| Learning and interchange | Harbor ATIF and Arrow IPC. Parquet is the default columnar shard writer via `parquet-rs`. Vortex is a consumer-qualified alternative via the Rust `vortex` crate (Part II §7.1). [ATIF RFC](https://github.com/harbor-framework/harbor/blob/main/rfcs/0001-trajectory-format.md) | Map calls, context transitions, copied steps and policy/token-level information; implement eligibility, lineage, reproducible exports and revocation. |
| Alternative canonical store | `iceberg-rust` and `parquet-rs` for teams prioritizing Iceberg interoperability. [Iceberg Rust](https://rust.iceberg.apache.org/) | Benchmark identical event/trace schemas, write amplification, deletion, concurrent commits and cold queries. Price the additional trace, JSON and search indexes. Keep the release protocol and public schema portable. This comparison measures a separate architecture against the Lance design. |
| Existing backends and accelerators | OpenObserve and GreptimeDB merit direct OTLP/trace/SQL comparison. Quickwit supplies an external text-search benchmark. RisingWave is a candidate for SQL on live state. ClickHouse or GaussDB(DWS) can publish derived hot tables. [OpenObserve](https://openobserve.ai/docs/architecture/) · [GreptimeDB](https://docs.greptime.com/) · [Quickwit](https://quickwit.io/docs/overview/architecture) · [RisingWave](https://docs.risingwave.com/get-started/intro) · [Huawei DWS ingestion](https://support.huaweicloud.com/intl/en-us/migration-dws/dws_15_0113.html) | Reuse a backend for serving if it wins the workload trial and passes tenant, delete, source-cut and exit tests. To replace the framework it would also have to demonstrate pinned multi-input exports, ATIF/RL fidelity and crash-correct publication. Those capabilities have not been established in this review. |

**Dependency policy.** Resolve one compatible Arrow/DataFusion/Lance family per binary and freeze `Cargo.lock`, `rustc`, feature flags, schema descriptor sets, connector commit, engine image digest and on-disk feature flags. Build a producer/consumer compatibility matrix in CI. Run Arroyo and any Ballista worker with its own pinned dependencies across a versioned IPC/RPC boundary when their DataFusion majors differ. Decline unsupported feature flags. Pin upstream dependencies by release or immutable commit. When a required MVP check exposes a Lance-owned gap, implement the fix in the sibling `lance/` checkout and add a regression there. Test the integration from `agent-trace/` with the exact candidate commit and a matching lockfile. Record its base, change, flags and results separately from the unmodified 14.0.3 build.

### 3. Public event model

#### Identity, time and topology

| Field group | Contract |
|---|---|
| Routing | `tenant_id`, `project_id` come from authorization. `source_ns` distinguishes independent producers; stable `identity_scope` names a trace or producer stream. Store `routing_epoch`, logical partition and immutable journal incarnation. Preserve external IDs alongside internal typed keys. |
| Facts and revisions | Native logical key `(tenant, project, source_ns, identity_scope, event_id)`; revision and `supersedes` are separate. A tool attempt has its own `attempt_id`; retries of a message delivery reuse its event ID. A source correction can change a value only under a declared revision rule. Distinct event IDs with identical payloads survive. |
| Trace relationships | `trace_id`, `span_id`, optional `parent_span_id`, `trajectory_id`, `run_id`, `session_id`, `agent_id`; a separate edge table supports `parent`, `link`, `spawn`, `join`, `send_receive`, `continuation`, `retry_of` and `corrects`. Endpoint includes trace, entity type and scoped identity. Access checks apply to both endpoints. |
| Clocks | Store UTC event time, optional source observed time, gateway ingest time and receipt commit time; preserve original precision and available producer epoch/sequence. Use monotonic source durations when available. Flag impossible durations, clock jumps and unknown timezone. Broker order is local delivery order. |
| Evidence | Type/event kind and mapping version, schema ID/fingerprint, status, error class, sampling/dropped counts, model/version, token fields, cost amount/currency, tool/call/attempt, content reference, source boundary and redaction profile. Charge with exact decimals; unknown costs and tokens remain null. Retain unknown permitted fields. |

**Adapters.** Native SDKs supply stable identifiers across retries. OTLP uses trace/span IDs and preserves span events, links, resource, scope and dropped counts. A completed exported span is a span observation. The adapter does not synthesize two independently observed start/end events. Namespace an OTLP span by `(tenant, project, source namespace, trace_id, span_id)`; compare canonicalized observation digests for exact retransmission. Divergent unversioned observations remain alternatives with an explicit conflict policy. A nested event without its own ID is addressable within a specific observation by ordinal. Do not claim exact logical dedupe if a producer reorders such anonymous events across differing observations. ATIF imports use source document identity and declared revision plus step/call identifiers. Native receipts also retain the transport byte hash; semantically equal reserializations use a separate mapped-content hash and mapping version. [OTel trace API](https://opentelemetry.io/docs/specs/otel/trace/api/) · [ATIF definitions](https://github.com/harbor-framework/harbor/blob/main/rfcs/0001-trajectory-format.md)

**Reducer.** For native events, apply the highest valid revision on the declared predecessor chain; quarantine divergent same-revision changes and expose the conflict. An old delivery cannot undo a terminal state. A valid correction/reopen can. A result that arrives before its call creates an unresolved relationship; it must not create another attempt on the later match. Never infer a causal edge from wall-clock proximity. Derive presentation order by a stable topological traversal of the scoped causal graph, using producer sequence where comparable and `(event_time, source_ns, logical_key)` to break ties among ready nodes. Put cycles in a deterministic flagged group; retain unresolved endpoints and cap traversal depth/visits. Store order keys/ranks with a versioned replay projection, so pagination does not recompute a whole graph. For very large runs, assemble in a resource-limited background job with disk spill; report a partial trace until the index for its cut is published.

**Example.** Agent A sends message M to B. B starts tool attempt 1, times out and starts attempt 2. The successful result for attempt 2 is received first, then a duplicate of that result, then a delayed failure for attempt 1. One normalized result belongs to attempt 2, its raw receipts remain auditable, attempt 1 ends in failure and the message edge remains visible even if B used a different trace ID. A delayed reward links to the run/attempt it evaluates and changes the label version. This case is a required regression fixture for both processing profiles.

#### Producer and instrumentation provenance

The normalized event and the governed replay projection carry nullable UTF-8 `producer_name`, `producer_version`, `instrumentation_name` and `instrumentation_version`, plus the existing source namespace, source schema and adapter/mapping revision. Assign stable field IDs in the registry. Missing values are SQL NULL. Retain the field origin where supplied. Identity, schema version, model version and adapter build cannot supply a missing producer library version.

| Input | Mapping at admission |
|---|---|
| Native batch | Read the declared producer and instrumenter name/version from the source envelope. A per-event declaration overrides the batch default for that event. Record which declaration supplied it. |
| OTLP/OpenInference | Map explicit service identity/version (when provided) from the resource to producer fields under the named adapter mapping. Map instrumentation scope name/version to the instrumenter fields. Keep the original resource, scope and permitted source evidence. Telemetry SDK version, when present, remains a distinct source attribute. |
| ATIF/JSON import | Use only explicit, documented producing-system or instrumentation fields from the pinned import mapping or a declared import manifest. Record manifest provenance separately. The importer's software version identifies the adapter. Preserve unknown or conflicting declarations in permitted evidence and flag the mapping conflict. |

G1 submits otherwise equivalent events with distinct event IDs from instrumenter versions 1.2 and 1.3, plus a third with omitted version. On native, OTLP and import fixtures where the mapping exposes these fields, retrieve the values 1.2, 1.3 and NULL after replay and adapter upgrade. A duplicate of the first event produces the original logical fact and provenance. Authorization restrictions on source attributes apply to the projections too.

##### Provenance across adapter upgrades

For each source, preserve the producer identity, instrumenter identity, source schema and immutable mapping version separately. Encode absence as null or an explicit presence state. Preserve an explicit source value such as “unknown” with its recorded type and original bytes under capture policy. Replay an old release with the mapping it records. A new interpretation is a derived generation with lineage to the original receipts.

**Acceptance · Ingestion, G1.** Send equivalent examples over all three routes with deliberately different producer and instrumenter versions, and one with the instrumenter absent. Upgrade the adapter, restart and replay. Verify original evidence hashes, native IDs and provenance at the old release, and explicit lineage for any recomputed projection.


### 4. Durable ingestion and publication

#### Receiving and acknowledging

Steps 1–2 and 5 apply to both physical journals. Steps 3–4 describe the segment-journal fallback. Part IV §1 supplies the corresponding OSS MemWAL steps.

1. Authenticate and rate-limit. Adopt a versioned capture policy before parsing or persisting sensitive bodies. Bound decompression/recursion and validate frame shape. Persist approved originals at the declared boundary (for example the uncompressed OTLP protobuf request); parsing/re-encoding protobuf can discard unknown fields. Where selective redaction forbids keeping a whole batch, keep a permitted per-item encoding and mark transformed fidelity. Never share mixed-policy raw bytes through an item-level link.
2. Stream large inputs to tenant/policy-scoped immutable objects. Verify length and content checksum on completion; an object-store ETag is a concurrency token, not a sufficient universal content digest. Reject client references outside the tenant's authorized namespace. Use immutable object generation/version IDs, capability-independent internal locators and a tenant-keyed digest for dedup where allowed. Pack small payloads; isolate erase domains or store independently wrapped keys. Record durable dependencies before acknowledging a reference.
3. Assign a trace-affine virtual partition. Microbatch many authorized records for a partition/cohort. Stage an encrypted immutable journal segment with length-delimited frames, ordinal map, per-frame disposition, digest and blob inventory. For a mixed-partition request, record a reference to the permitted request evidence once and map each child to its ordinal; bound the lifetime of that evidence by its most restrictive policy. Keep published coordinates independent of future broker offsets.
4. Register the segment in a short transaction. Compare the partition's current generation and next batch sequence, claim `(partition_incarnation, producer_batch_token)`, insert digest/count/object version, extend the contiguous sequence, and create an outbox entry when notifications are enabled. Verify all object references are protected by stage pins/leases through publication. Return success only after the durable transaction and object store both satisfy the selected failure model. A receipt is `(incarnation, partition, batch_seq, ordinal)`. Durable multi-AZ catalog storage and fencing on failover are deployment prerequisites for this profile.
5. On a lost reply, lookup the token and compare the content digest; the same token/digest returns the recorded disposition, including the previous receipt for an accepted batch or terminal `ABORTED` for an aborted reservation within the lookup horizon (Part IV §1). A conflicting digest is an error. Clients without stable tokens may create a new receipt. A partial multi-partition native request returns per-item outcomes. For OTLP wait for all admissible records before success, report permanent rejected counts via partial success; on transient failure use a retryable response and tolerate re-delivery of already committed subsets. Quarantine acceptance is available only under a declared capture contract and never means a successfully normalized event.

The source coordinate ordering is per partition. Repartition by introducing a new routing epoch, draining to a registered old frontier, and atomically publishing the cutover plus a map for in-flight retries and long-running traces. Fence the old writer. Keep both epochs readable until their retention obligations expire. Lagging consumers read the receipt directory by range; notifications only wake consumers and may be lost or duplicated.

#### Catalog records and atomic visibility

| Metadata record | Key and invariant |
|---|---|
| `source_head`, `receipt_batch` | One head per journal incarnation/partition. Unique `(incarnation, partition, seq)` and unique batch token within that scope. Positions are contiguous through `next_seq`; stored digest/count verifies a retry. Catalog stores segment pointers and ranges, not per-event rows. |
| `work_intent` | Pipeline version, partition set, fixed input cut `[lo,hi)`, predecessor release, digest of plan/schema and writer generation. Persist the proposed cut **before** staging; a restart adopts that cut rather than choosing the next wall-clock batch size. |
| `segment`, `release`, `release_head` | Immutable segment ID, exact Lance dataset URI/version, digest and statistics. Release contains parent, persistent tree root of active segments, source vector, per-table dependency roots, policy classification and transformative code IDs. A scoped head points to exactly one published root. |
| `output_arbitration`, `repair_dependency` | Per `(query_generation, group_key, window_bounds)` owner (`FAST` or `REPAIR`), repair epoch, authoritative cut and current revision. Durable dirty-key/dependency edges cover old and new groups, join sides and downstream query instances. Repair ownership expires only through verified handback, never by a wall-clock lease timeout. |
| `pin`, `outbox`, `revocation`, `migration` | Query/export/repair pins and expiry; idempotent downstream notices keyed by release; monotonic policy epoch and suppression records; durable migration state. Use tenant/policy domains and deduplicate by operation ID. Dataset pins reference only their reachable dependency closure. |

**Publish protocol shared by raw, normalized, streaming and compacted outputs.** Each worker writes new physical tables under an isolated attempt prefix. The proposed baseline uses physically sealed Lance segments, each containing one or more fragments, with immutable published URI/version pairs. Concurrent writers never append to a public shared `latest` table. A replacement catalog can also stage private branches if it proves equivalent isolation. Build and checksum an immutable change manifest with every input interval, output ref, count, schema and required pins. In one catalog transaction, recheck the writer fencing generation, schema/policy epoch, expected predecessor, active input set and contiguous `lo`; insert commit ID, switch the release root, advance progress and enqueue notices. For continuous outputs, the same transaction MUST check and update the applicable output-owner/repair-epoch preconditions described in §6.

**Atomic-publication domain closure.** Before processing, the planner computes the complete publication write set: output rows and roots, every old/new output leg, touched arbitration pages and ownership shards, applied-change IDs, operator-state roots, input-coverage updates, applied downstream invalidations and required dependency updates. Every write participating in one logical atomic generation MUST reside in one serializable release domain, and the publication transaction MUST verify the expected owner/epoch/revision/predecessor preconditions for that entire set. If the set crosses domains, reject or replan before processing, or colocate/repartition it at a sealed aligned checkpoint. Independent commits MUST NOT expose an intermediate generation. A cross-domain `ReceiptCutSet/v1` can compose independently committed inputs for reads; it cannot substitute for atomic publication of one moving output. Invalidations addressed to another output relation are carried by the durable invalidation outbox defined in §6; the outbox record, not the downstream state change, belongs to this write set. A release uniquely identifies a logical transition. A fencing takeover uses the existing logical intent; the writer's attempt UUID is separate.

```text
if commit_id already published: verify stored intent and output identity; return its release
if generation, predecessor, inputs or lo fail validation: abort and reload
if any staged dependency is incomplete or revoked: abort
atomically register release + head + source progress + notification intent
```

A committed retry resolves the first winning attempt. Different files from a later losing attempt are garbage, even if they encode equivalent rows. CORE readers open only sealed or materialized table versions from the selected release. The publisher selects registered receipt ordinals before revision folding or writing derived rows. The optional LIVE_MEMWAL reader must enforce the same membership through Part IV §1. A timeout at commit triggers a durable lookup by logical commit ID before retry. Compaction replaces exactly the active input set, retains concurrent delta segments, and publishes a new root with unchanged logical source coverage. Rebase a disjoint change after verification; retry overlapping compaction against the new active set. Keep all still-visible physical files until reader/snapshot pins and policy permit retirement. Independently compaction-safe release roots avoid table-head scans and the need for a cross-engine distributed transaction.

**Consistency scope.** Ordinary requests pin a tenant/project release or a named dataset cut at start. The catalog reads multiple heads in one consistent metadata snapshot when assembling a cross-table release. Validate dependency closure and exact source coverage. A derived table at frontier 90 cannot be represented as covering the raw table's frontier 100. A query requesting aligned inputs pins retained versions at a common compatible cut or waits/returns `CUT_UNAVAILABLE`; never substitute an unrelated latest version. An explicitly asynchronous view returns each table's cut. Multi-domain administrative exports materialize an immutable vector after applying this same dependency check. Authorized multi-domain live queries use `ReceiptCutSet/v1`: an ordered set of immutable per-domain `ReceiptCut/v2` descriptors and digests, with exact domain coverage for every statement operand. Each domain retains its own receipt vector, routing epoch and policy fingerprint. The set is a pinned composition of independent domain cuts, not a claim of a globally serializable instant. Missing pins, dependency coverage or physical proof in any participating domain cause equivalent sealed fallback or `CUT_UNAVAILABLE`; a partial answer cannot be labelled exact. Revocation in any participating domain invalidates its cursors and requires a fresh authorized query. Result metadata exposes every domain vector. Short metadata transactions and per-domain heads avoid a global commit per event.

#### Crash and backlog behavior

| Fault point | Recovery outcome and invariant |
|---|---|
| Before object completion or after object write but before receipt registration | No client success. Retry the upload/registration by batch token. Reap unreferenced objects only after the staging lease and a two-pass reachability check. |
| Receipt committed; gateway, disk or notification relay lost | Recover receipt by token or partition scan from the HA catalog. An optional broker outage does not block canonical consumption. Verify referenced object digest. |
| Worker dies before publish | The public root and frontier stay at the predecessor. New lease owner adopts the persisted cut or explicitly cancels its intent and replans; staged files remain invisible. |
| Publish succeeds; offset acknowledgement or checkpoint reply is lost | Read committed output and cut, match the logical intent, resume at `hi`. Duplicate notifications do not add a second logical contribution. |
| Raw normalization, quarantine, schema service or index is unavailable | A permitted known ingress profile can keep writing receipt batches, including declared raw-only quarantine. Fail closed on unknown capture policy. Normalization and index outages do not stop raw preservation. |
| Journal retention approaches lag | Enforce a floor at the oldest raw/archive coverage still needed. Backpressure before storage limits, extend retention or hand off verified immutable segments to canonical raw ownership. A raw range becomes eligible for journal retirement only after durable canonical coverage and a tested path for lagging consumers to replay it. For MemWAL the coordinator must also protect stale-writer collision evidence and commit the deletion permit described in Part IV §1. |
| Repair races with fast publication or repair worker fails | Serializable output arbitration either fences the fast write first or rejects the repair and retries against a dominating cut. A failed repair leaves the key repair-owned or safely fast-owned according to the committed intent; timeout never silently returns ownership to fast. New changes follow the committed owner. |
| Catalog recovery or corruption | Fence old writers, restore transaction log and catalog snapshot, verify referenced releases and digests, replay current suppression ledger and output-arbitration state, then catch up. Block reads or writes whose evidence cannot be verified. Independent regional copies have explicit lag and failover authority. |

#### 4.1 Where agents send traces

**Deployment decision.** The direct and forwarding-only routes in this section use the same standalone Rust admission service. The actor-hosted topology in §4.2 uses the same Rust code inside the writer actor. Direct Rust is the reference and the default for a new installation. Use Ray Serve when a team already operates it as the required network entry point or needs a Ray-specific request adapter. Running an agent on Ray alone is sufficient reason to test the SDK from a Ray worker, but adds no requirement for a second server. The sequence below follows the forwarding-only route.

| Route | Who receives the first request | Who accepts responsibility for the events |
|---|---|---|
| Ray gateway | A Ray Serve HTTP proxy dispatches to an async, stateless ingress replica. The replica forwards the approved wire representation to Rust and waits. | Rust authenticates the principal, applies capture policy, writes the approved evidence and registers the durable receipt. The replica relays the outcome. |
| Direct Rust | The SDK or OpenTelemetry collector calls the Rust HTTP/gRPC listener. A Ray task or actor can use this same route. | The identical admission service runs with the same tenant scope, receipt ledger, journal selection, deadlines and publication rules. |

**Framework boundary.** All canonical processing and durable admission code remains Rust. An operator may deploy a small Python Serve ingress handler at the external gateway as deployment glue. It owns transport forwarding and capacity limits. Ship its example and versioned configuration separately from the Rust services, include it in the gateway deployment inventory, and test it as a client of the Rust contract. A deployment advertising the exclusively Rust service-process profile uses the direct listener. Ray Data, a queue actor and Ray object storage add no required step to either route.

**Wire contract.** For the forwarding-only profile, support native batch HTTP and OTLP/HTTP at `/v1/traces`. Forward the body and an allowlist of encoding, content-type, deadline, authenticated identity/delegation and native idempotency metadata. Scope tokens by authenticated producer and partition incarnation. Preserve the capture boundary and do not log credentials or bodies at the gateway. Rust verifies the original credential or a short-lived, audience-bound delegation with a trusted service identity before deriving tenant and project. Strip user-supplied impersonation headers. Bound compressed and decompressed sizes and concurrent in-flight bytes. Preserve the native receipt, OTLP content type, response body, status and retry hints. Direct Rust also implements OTLP/gRPC. Ray/gRPC is a separately qualified option requiring registration of the OTLP service and proof of the promised payload fidelity. Ray's proxy supports gRPC, but a parsed and reserialized protobuf message cannot establish byte-identical input evidence. [Ray Serve HTTP](https://docs.ray.io/en/latest/serve/http-guide.html) · [Ray Serve gRPC](https://docs.ray.io/en/latest/serve/advanced-guides/grpc-guide.html) · [OTLP](https://opentelemetry.io/docs/specs/otlp/)

**Example and failure boundary.** An agent sends native batch `B42` containing result `e19`, the success of parcel lookup attempt `a2`. The immutable token and content digest survive forwarding and retries. For the MemWAL trial the admission owner follows Part IV §1. It reserves a position, verifies a durable journal write and referenced objects, registers the batch, and returns a receipt. The segment fallback stages immutable bytes and registers them under Part II §4. The agent may receive success before a worker publishes a queryable trace. Time those milestones separately.

```mermaid
sequenceDiagram
    participant A as Agent SDK
    participant G as Ray Serve
    participant R as Rust admission
    participant J as Durable journal
    participant C as Receipt catalog
    A->>G: Submit B42
    G->>R: Forward authenticated batch
    R->>C: Reserve or resolve scoped token
    R->>J: Append approved bytes durably
    J-->>R: Confirm stored bytes
    R->>C: Commit verified receipt
    C-->>R: Confirm commit
    R-->>G: Return receipt
    G-->>A: Relay receipt
```

If the gateway dies after commit, the SDK sees a lost reply. Within the token horizon, replaying the same token and digest on an authorized route returns the existing receipt. A different digest under that token is a conflict. If the catalog still shows an intent, the fenced owner resolves the stored coordinates and digest before completing or aborting it. Retryable overload or an upstream timeout leaves the outcome unknown to the caller. Set a finite Serve queue bound, propagate backpressure, respect deadlines and give one layer ownership of retries with backoff and jitter. A route change requires the same authenticated scope and admission ledger. A gateway-only installation may keep direct access private. [Ray Serve failure model](https://docs.ray.io/en/latest/serve/architecture.html) · [Serve overload controls](https://docs.ray.io/en/latest/serve/production-guide/best-practices.html)

**Direct comparison run.** Start from a fresh ledger in a second test environment. A collector independent of Ray submits the same B42 fixture to the Rust listener and receives its native receipt. Lose the first reply and resubmit B42. Verify the same-receipt guarantee within that environment and the same logical events and attempts across deployments. Physical receipt coordinates can differ between environments. Take Ray offline during this test and confirm the independent collector still reaches Rust with its configured credentials. The direct listener accepts standard OTLP/HTTP and OTLP/gRPC trace exports in addition to native intake.

A normal OTLP exporter can lack a stable native batch token. Return standards-compliant full success, partial success or retryable error as appropriate. A client must not retry a populated OTLP partial-success response. On ambiguous transport failures, expect retransmission and fold deterministically identifiable span observations under Part II §3. State the weaker deduplication behavior for anonymous observations. The native same-receipt example applies only to a stable token within the published horizon. [OTLP response semantics](https://opentelemetry.io/docs/specs/otlp/)

**Worked incident.** One root run `p7` in trace `tr7` answers a parcel query in eight seconds. The first lookup `a1` runs from +0.5 s to +6.5 s and times out. A second attempt `a2` runs from +6.6 s to +7.4 s and succeeds. It carries an explicit retry link to `a1`. Batch `B42` carries its success. After a lost reply, the SDK resends B42. Later a different batch brings `e17`, the original timeout for `a1`. A reader pinned to release R42 sees one confirmed success and an outstanding first attempt. R43 adds the timeout, revises the count of confirmed failed attempts from zero to one and retains the successful root run. The events below show selected native fields. The release, IDs, timestamps and numbers are synthetic.

```json
[
  {"trace_id":"tr7","run_id":"p7","attempt_id":"a1","event_id":"e17","kind":"tool.finished","status":"timeout","event_time":"2026-11-20T10:00:06.500Z"},
  {"trace_id":"tr7","run_id":"p7","attempt_id":"a2","event_id":"e19","kind":"tool.finished","status":"ok","event_time":"2026-11-20T10:00:07.400Z"}
]
```

**Qualification and rollout.** Implement the direct Rust listener and producer ledger first. Point the Ray handler at that exact listener. Replay identical native and OTLP fixtures through both routes, under the same authorization and load. Use two producers and two shards. Kill a replica before forwarding and after Rust commits but before it relays the response. Also kill a Rust owner after a journal append and before catalog commit, and pause workers during intake. Require recovery of every acknowledged item, exactly one native receipt for each identical scoped retry within its horizon, two genuine tool attempts, equivalent authorized traces at the same release and protocol-correct overload/partial-success responses. With the two routes at equal accepted throughput, compare client-to-durable-ACK P50/P95/P99, queue wait, ACK-to-trace visibility, bytes copied, CPU/memory, rejects and cost per million events. Record the extra gateway cost against a deployment-specific budget before enabling it. The team can retire the gateway profile by draining it and repointing authorized clients to Rust with the same receipt contract. These are proposed tests.

#### 4.2 Deploying ingestion and projection as Ray actors (optional)

**What runs where.** In the direct deployment, one Rust process accepts batches and owns journal writers, and a second Rust process projects accepted data into trace tables. Both use embedded Lance libraries against shared object storage. PostgreSQL records accepted input and published output. The receipt journal is the replayable input dataset. A projection worker is a process that reads it. Neither deployment needs a separate LanceDB server.

A team already operating Ray can host these responsibilities under `RAY_ACTORS`. This is a proposed deployment profile. Use an application image containing compatible Ray/Python versions and the compiled Rust extension, for example a PyO3 wheel. Give each actor one long-lived Rust handle. Pass a batch or an input-range descriptor across the Python boundary and run parsing, Arrow conversion and Lance I/O in Rust. Keep blocking work off the Serve event loop. Include extension builds, Python runtime and Ray/KubeRay versions in the deployment inventory. [Ray Serve on Kubernetes](https://docs.ray.io/en/latest/serve/production-guide/kubernetes.html) · [PyO3](https://pyo3.rs/)

| Runtime role | What the process owns | Persistent record and recovery |
|---|---|---|
| Ray Serve ingress replica | HTTP/gRPC adapter, request limits, deadline and routing to the shard owner. Rust verifies identity and capture policy. Forward permitted bytes or a reference to already permitted bytes with trusted scope. | Wait for the owner's registered receipt before reporting native success. Any replica can route a retry. A cached actor address has no authority to write. |
| Ray Core journal-writer actor | Rust `trajectory-ingest` and `trajectory-journal`. One actor may own several partitions. For the MemWAL profile, each owned shard has an active Lance `ShardWriter`. | Reserve a scoped native token and sequence, wait for the durable write and admitted blobs, register the verified range, then return the outcome. The segment-journal alternative registers immutable objects under the same acceptance contract. |
| Ray Core projection actor | Rust `trajectory-writer` and `trajectory-reconcile`. Claim a bounded input range, normalize and deduplicate, assemble edges and replay order, then stage exact Lance table versions. | Commit the input position and table versions together against the expected predecessor and worker generation. A replacement reads the last committed release and resolves any unfinished intent. |
| Pool controller | Reconcile desired writers and processing capacity with current shard assignments and the backlog. On Kubernetes, deploy Serve with KubeRay RayService and supervise the controller and Core actor lifetimes explicitly. | Rebuild assignments from catalog ownership, recovery intents and published frontiers after restart. Configure Core restart/retry settings. Actor names, queues and handles can be recreated. |

```mermaid
flowchart TD
    S["SDK or OpenTelemetry collector"] -->|HTTP or gRPC| G["Ray Serve ingress"]
    G -->|Route permitted batch| W["Journal writer actor with Rust"]
    W -->|Append recoverable input| J[("Receipt journal in object storage")]
    W -->|Register input range| C[("PostgreSQL catalog")]
    J -->|Read accepted bytes| P["Projection actor with Rust"]
    C -->|Last published range| P
    P -->|Stage new versions| T[("Lance trace tables")]
    P -->|Publish versions and input position| C
```

**HTTP and gRPC.** Expose the native batch HTTP route and standard OTLP/HTTP `POST /v1/traces`. For OTLP/gRPC, register the generated OTLP trace servicer with the Serve proxy and implement the unary `TraceService/Export`. Return the OTLP response type and retry/partial-success semantics. The native endpoint returns its own receipt. With several Serve applications, configure application routing metadata at the collector or trusted ingress, or use a dedicated single-application endpoint. Test an unmodified collector. Document whether the capture preserves original transport bytes or decoded protobuf fields. If a policy forbids persisting unapproved data, qualify the full proxy/actor path, including object spilling, request logs and failure capture, before passing that data through Ray. [Ray gRPC endpoints](https://docs.ray.io/en/latest/serve/advanced-guides/grpc-guide.html) · [OTLP protocol](https://opentelemetry.io/docs/specs/otlp/)

**How a writer moves.** Mark the old assignment as draining, stop admitting new work on it, and let in-flight receipts complete up to the drain deadline. A new owner obtains a higher catalog epoch and fences the old physical Lance writer before reopening admission. Recover pending reservations by immutable coordinates and digest. Catalog commits check the current generation. The maintenance coordinator must preserve physical writer fencing through WAL/SSTable collection as specified in Part IV §1. Run the stalled-writer fixture during actor handoff. A crash or expired deadline enters the same recovery sequence. In the segment-journal variant the catalog fences registration of immutable candidate objects. Ray restarts reconstruct process memory from the constructor. Durable recovery comes from the catalog and object storage. [Ray actor recovery](https://docs.ray.io/en/latest/ray-core/fault_tolerance/actors.html) · [Lance MemWAL](https://lance.org/format/table/mem_wal/)

The following retry assumes the previous owner registered B42 and died before the reply. When registration is still pending, the new owner verifies the journal bytes before resolving the reservation.

```mermaid
sequenceDiagram
    participant S as SDK
    participant G as Serve ingress
    participant W as New writer
    participant C as Catalog
    participant L as Lance shard
    S->>G: Retry B42
    G->>W: Route to owner
    W->>C: Acquire next epoch
    W->>L: Fence old writer
    W->>C: Look up scoped token and digest
    C-->>W: Original receipt
    W-->>G: Return receipt
    G-->>S: Relay receipt
```

**How a projection moves.** Stop assigning new ranges to the draining actor. Let it publish an in-flight range or abandon its lease. A replacement checks the logical commit ID and predecessor before replay. If the previous publish succeeded and the response was lost, resume after the committed range. If only the files were staged, readers continue using the prior release. Where order matters, schedule successive ranges for one partition or dependency domain in order and process independent domains concurrently.

**Scaling and monitoring.** Serve scales ingress replicas on ongoing requests. The pool controller sizes writers using per-shard input throughput, durable-ACK latency and capacity to take additional shards. Size projection on unpublished bytes and age of the oldest accepted batch. Cap parallelism at available independent ranges and storage/catalog capacity. Use a cooldown and drain on scale-down. The Ray cluster autoscaler supplies pods for unsatisfied actor resource requests. A burst can therefore end, allowing Serve to scale down, while projection scales up to drain the journal. Publish replica health, request errors and latency to the Ray dashboard/Prometheus. Add application metrics for durable ACK, oldest outstanding receipt, ACK-to-query visibility, shard handoffs and failed publications. [Serve autoscaling](https://docs.ray.io/en/latest/serve/autoscaling-guide.html) · [Cluster autoscaling](https://docs.ray.io/en/latest/cluster/kubernetes/user-guides/configuring-autoscaling.html) · [Serve monitoring](https://docs.ray.io/en/latest/serve/monitoring.html)

**Qualification with two partitions.** Run the same parcel fixture and independent expected results under direct Rust and the actor profile. A native retry retains its scoped token and digest. A normal OTLP exporter follows its own weaker identity contract.

| Injected condition | Evidence required before enabling the profile |
|---|---|
| Kill the writer after append, then retry B42 through another replica. Repeat with a lost reply after registration. | The successor fences the stale owner, resolves the reservation and returns one registered native receipt within its horizon. Every acknowledged byte is recoverable. |
| Kill the projector after staging, then after catalog publication. | Readers see a complete prior or new release. Restart produces one logical contribution. The late timeout still corrects the failed-attempt count from 0 to 1. |
| Send a burst, stop ingress and remove a busy actor during drain. | Show endpoint and projection replica counts separately, all assigned shards accounted for and published backlog draining to zero. No loss or duplicate contribution. |
| Send real OTLP/HTTP and OTLP/gRPC traffic under overload, with a partial rejection and a collector retry. | Protocol response, retry behavior, evidence fidelity and permitted payload capture match the advertised direct contract. Record client-to-durable-ACK and ACK-to-query P50/P95/P99, allocations or copied bytes, throughput and cost at equal accepted load. |


#### 4.3 Choosing storage for the receipt journal

The reference writer groups small records and waits for a durable object-store write and catalog registration. Instrument time waiting to form a batch, time to finalize referenced payloads, journal persistence, catalog reservation and commit, and total client-to-ACK latency. Record stage timestamps so overlapping work is counted once in the end-to-end measurement. Measure ACK-to-query visibility separately. On a quiet shard the first record can wait nearly the 250 ms fixed-timer comparison interval. Compare shorter or adaptive flush settings under sparse, steady, and burst traffic at the same fault tolerance and offered load.

| Journal option | Receipt condition | Recovery and promotion decision |
|---|---|---|
| Object storage, reference profile | Finalize the object-durable journal range and all promised dependencies. Register them in the catalog before replying. | A replacement writer can verify the retained range. Tune batching first and measure tail latency, request rate and cost. |
| One writer's local NVMe | Use it as temporary staging or a read cache. Issue the normal durable receipt only after shared storage and catalog registration complete. | Loss of both the writer and its local disk must be recoverable. A local flush alone cannot satisfy the node-loss contract. |
| Replicated NVMe write-ahead log (MVP E21) | A fenced owner waits for a durable quorum in the declared failure domains, for any referenced media segments to be durable, and for HA catalog registration in the reference variant. The independently gated replicated-decision variant is specified below. Record the logical range and its recoverable location. | Projectors can consume committed ranges while a background job archives them to object storage. Publish and verify an archive range map and checksums before reclaiming log space. Size capacity for an archive outage and apply backpressure before exhausting safe retention. |
| Replicated decision with asynchronous catalog publication, optional variant | The synced quorum decision defines the exact accepted request and ordinals. Its successors can recover all promised dependencies. | Qualify node-plus-disk loss before the first asynchronous checkpoint. Keep the reference path available until this variant passes. |

MVP v0.5 requires the replicated NVMe implementation and comparison under E21. For subsequent deployment selection, use stage timings to determine whether object-store persistence limits the agreed ACK target. Validate an existing implementation's quorum, disk flush, fencing, membership changes and recovery on the selected fault model. This changes the physical journal under the receipt contract. The trace tables still use Lance. For the deciding trial, pause archival, acknowledge a batch, permanently remove the writer node and its disk, then retry on a replacement. Recover every acknowledged item and promised blob from surviving storage, preserve native receipt identity, and replay without double counting. Compare P95/P99 and cost per million accepted events with the tuned object-backed profile. These are proposed experiments. [Lance MemWAL](https://lance.org/format/table/mem_wal/) · [Example of durable quorum acknowledgement](https://bookkeeper.apache.org/docs/api/ledger-api/)

**MVP journal evidence · 24 November 2026.** On MinIO, Stage D recovered every test request with an independent Lance 14.0.3 reader. Grouped and separate durable puts returned the same writer-local ranges for different WAL entry/offset pairs. The per-request physical-position check stopped the trial at step 12. Reopen it when the writer can identify the durable location of each put across grouping and writer restart. Stage F used the segment journal on one host at 1,000 events/s for 30 minutes. It reconciled 1,800,000 events across a midpoint ingest restart. P95 durable ACK was 16.824 ms and P95 ACK to first committed run was 1.822 s. The 100,000 events/s production qualification and paired phrase-search comparison remain open. [Stage D trial](Agent_Trajectory_MemWAL_Trial_v0.1.md) · [Stage F qualification](Agent_Trajectory_Stage_F_Qualification_v0.1.md) · [Benchmark data](benchmarks/stage-f-segment.json)

**MVP acceptance · E14.** Re-run Stage D on unmodified Lance 14.0.3 and compare each returned range to the independently observed physical location for grouped and separate puts across a writer change. Re-run the Stage F segment workload on fresh storage. Check the producer ledger, retry across the restart, and verify the 5 s P95 ACK-to-visibility gate. Retain both results, backend decision, build, seed, hardware, raw timings and observed counts in the dated qualification record. The previous latency values are comparison points. E21 separately qualifies the replicated NVMe blueprint.

**E14 candidate qualification.** When the MVP needs MemWAL per-put positions, extend the Lance writer so each successful durable put identifies its physical WAL entry and batch range. Run the candidate pinned by commit alongside the baseline in separate builds and storage prefixes. An independent reader must match every acknowledged request and digest to its reported entry and range after grouped puts, separate flushes, and writer restart. Crash between durability and reply, retry, and attempt a write from the fenced predecessor. Retain pinned ranges through collection, then release the pin and verify third-process replay from the sealed handoff after eligible WAL entries are reclaimed. Record both verdicts. Use the segment journal while a candidate gate is open. Production selection still requires the applicable P0S/G1 fault, recovery and safe-collection checks.

##### Bounded ingestion flush and replicated receipt decisions

Flush a compatible partition batch on the first of its byte limit, terminal root span, explicit flush request, idle interval or maximum age of its oldest queued event. The age deadline never resets when another event arrives. Flush starts the durable write and cannot acknowledge a request. Apply tenant fairness, bounded queues and backpressure during terminal bursts. Publish the chosen thresholds per deployment. The fixed 250 ms timer is the comparison policy. Trial 512 KiB and 15 ms idle alongside an independently chosen maximum age, then tune against measured ACK and object request cost.

The reference backend finalizes promised payloads and commits authoritative HA registration before ACK. An optional replicated-decision variant may publish catalog summaries asynchronously only after a fenced quorum has durably committed the full admission decision. That record binds domain, owner term and partition incarnation, scoped request token, intent digest, logical sequence, ordinal dispositions, immutable blob versions/digests and a replayable commit position. A new leader must preserve the committed prefix under the declared failure and membership-change model. Regenerate any local `redb` lookup from the committed prefix. Retain decisions and archive maps through the receipt, replay and collection horizons. A matching retry returns its original outcome. A mismatched digest conflicts. A timeout with uncertain outcome resolves against the authoritative decision before reuse. Each backend qualifies its own decision boundary. [Replicated-log safety](https://raft.github.io/raft.pdf)

**Acceptance · Storage, G0/G1.** Compare both batching policies on the same backend before comparing backends. Include trickles, bursts of terminal spans, media finalization and archive outage. Permanently lose the leader and its disk between append, decision, reply and checkpoint. Retry the same token through another client, resume the stale owner, and require the same receipt or documented precommit outcome. Measure p99 ACK, oldest age, fsyncs, throughput and cost at equal durability.


### 5. Tables, lookup and scale

| Logical table | Grain and key | Placement/read pattern |
|---|---|---|
| `raw_receipts`, `quarantine` | Receipt coordinate, source frame/ordinal, disposition, schema, safe capture ref and digest | Ingest time/cohort/partition. Shared ownership can retain a journal object as raw evidence using byte-range descriptors; metadata scans project typed columns without loading bodies. |
| `events`, `event_changes`, `identity_index` | A logical fact/revision, before/after change and exact dedupe key with source digest/revision | Bucket by stable scope; append immutable changes and compact current state. Batch-probe an exact partitioned sorted key index; keep recent resolved entries in a bounded cache. Identity history shares the normalized release frontier. |
| `span_state`, `trace_header` | Span key/trace key with state, first/last times, completeness, counters, revision | Hash tenant/project/trace; use a separate tenant/time-ordered header projection for latest-N. Avoid sorting every historical trace per request. |
| `runs` preview projection | Published run revision and policy-scoped text prefix for selected fields | Preserve full payload references, classify per field, bound bytes per response and resolve visible revisions before selecting a cached prefix. |
| `trace_edges`, `replay`, `trace_directory` | Typed endpoints; ordered replay entry; trace-to-segment/range directory with coverage | Hash trace and sort by trace and stable replay ordinal within pinned projection. Lance maintains the trace directory and merges entries as fragments change. Very large traces use ordered chunks with continuation cursors. |
| `payloads`, `labels`, `features` | Scoped payload key with checksum/length/class; versioned evaluator reward or feature per subject/time | Separate sensitive content from metadata; feature tiles and embeddings use explicit model and dimension. Fetch blobs on demand. |
| `window_fast`, `window_repair`, `window_changes`, `repair_dependencies`, `dataset_manifests` | Fast base and authoritative repair value per `(query_generation, group_key, window_bounds)`; owner/epoch/cut/revision; dirty-query and downstream dependency edges; dataset ID/version | `window_current` is a governed read contract resolving arbitration, not an independently writable table. Publish replacements/tombstones with dependency cuts. Pin training membership with feature, label and content versions. |
| `window_deltas` | Idempotent change or generation replacement per query, group and source vector | Apply II §6 aggregate-specific reconciliation and atomic ownership. |

**Physical Arrow contract for the first implementation.** Map OTLP `trace_id` to `FixedSizeBinary(16)` and `span_id` to `FixedSizeBinary(8)` in the OTLP projection; keep arbitrary native source IDs in their own lossless field. Use UTC `Timestamp(Nanosecond)` in the supported signed range with original source precision/representation retained on overflow; never wrap. Use unsigned integers for source positions and token counts, an exact `Decimal128` with published scale plus ISO currency for monetary amounts, nullable typed enums for known statuses alongside the source value, and a versioned binary JSON extension for attributes. Store `payload_ref` as a struct of scoped object ID, immutable generation, byte range, digest algorithm/value, media type and policy class. Normalize links into rows rather than copying a growing graph into every event. Assign registry field IDs independent of Arrow field order and bind them to each segment's Lance fields. Validate signed/unsigned, UTC precision and decimal behavior in Flight, the ATIF adapter and each enabled export writer and reader (Part II §7.1).

**Hot input and cold layout.** The comparison workload starts with 64 virtual journal partitions, a fixed 250 ms flush timer and a byte cap. Compare the adaptive policy in §4.3 on the same admitted traffic. At 100k metadata events/s and an illustrative 2,000 serialized metadata bytes/event, a uniformly loaded partition accumulates about 0.78 MB per timer interval. Across the cluster this implies up to 256 populated journal batches/s at timer flush, before retries, blobs or skew. Packing lightly loaded ranges across compatible sources and adaptive flushing can reduce object/catalog overhead. A bursty tenant can have dedicated routing groups. Do not partition into tenant × hour × every hash bucket unconditionally. Seal analytical segments across several input batches; compact small segments toward an initial 128–512 MiB compressed target only where read amplification supports it. Fresh temporary segments satisfy visibility deadlines while independently scheduled compaction pays down measured debt.

**Metadata-domain scaling.** Each journal incarnation/partition owns its contiguous receipt head and token scope. Ordinary release heads are scoped to a measured tenant/project or partition-group dependency domain; cross-domain named cuts are descriptors over immutable component roots, not global write transactions. Schema and policy epochs are scoped to their affected dependencies. Retry-token records have a published lookup horizon and are then compacted or expired according to that contract. Sealed receipt ranges move from hot rows into immutable range-directory leaves with checksums and a retained operation index for ambiguous-commit recovery within the advertised horizon. Output-arbitration pages are sharded by output key; a publication has a declared maximum touched-key/shard budget and never requires a global arbitration lock. After verified handback, historical repair pages may compact while the base retains the absorbed epoch needed to reject stale writers. A migration, compaction or policy change MUST NOT stop unrelated domains. A dataset export retains the exact reachable table versions, blobs, schemas and policy evidence it uses, but does not pin unrelated sibling segments or all ancestors of every upstream release. G5 measures hot-domain CAS/lock contention, release-root and arbitration-page depth, token lookup after directory compaction and restore at the projected retained metadata population.

**Directory scaling.** A release references a copy-on-write tree keyed by table, cohort, partition, time range and segment range with statistics. Reuse unchanged subtrees. The release catalog binds the participating Lance datasets and their versions. Within each pinned dataset, Lance maintains the trace directory, locates matching chunks and prunes scans by tenant, range and statistics. A gigantic trace may stripe *physical* chunks across workers while retaining stable logical ownership. If one trace exceeds a single ingestion partition's capacity, apply quota or explicitly split by declared span group, record every substream in its directory, and use causal links for reconstruction. No hidden change in order or dedupe scope is allowed. Benchmark shard splits, giant-trace fan-in and cold metadata GETs.

**Dedupe and identity lifecycle.** The public normalized relation guarantees exact logical dedupe for stable keys only within the declared identity scope and retained identity horizon. Each scope has an explicit lifecycle: `ACTIVE`, `SEALED`, `REACTIVATED` and `RETIRED`; long-running traces may extend the horizon under quota. Persist compact exact key/revision mappings for the promised horizon and rebuild them from authorized raw receipts. Co-locate a scope's keys during resharding or perform a documented cross-epoch lookup with a hard maximum lookup-level and cold-probe budget. Process repeated keys within a microbatch in one reducer and atomically publish the index delta, normalized facts and change stream. An identical prior fact produces no change. A conflicting fact produces a conflict row; an explicit higher revision produces a retraction/replacement. The raw relation deliberately counts each accepted receipt.

An input outside the horizon receives an explicit out-of-horizon outcome, restricted re-import or declared weaker-dedupe handling; a cache expiry cannot shorten the published promise. Privacy erasure takes precedence over identity retention. If a legally permitted, minimized suppression token can recognize a prohibited retry, its custody, expiry and security properties MUST be specified; otherwise the platform uses restricted re-import or the declared weaker class. It MUST NOT retain erased identity history merely to preserve exact dedupe, silently reject a valid new action or silently accept a duplicate as exact. Benchmark active/sealed ratios, long-trace reactivation, cross-epoch probes, rebuild throughput and the interaction of erasure with later retries.

**JSON contract.** Preserve approved wire evidence separately and build a typed envelope plus Lance JSON analytical column. Use a platform grammar with `$`, named or escaped object keys and zero-based numeric array indices. Preserve Unicode code points, case and array order. The portable extraction kernel returns a value state from `valid`, `absent`, `json_null`, `type_error`, `duplicate_key_ambiguous`, `numeric_overflow` and `invalid_encoding`, plus a value only for `valid`. SQL functions may map selected non-value states to SQL `NULL` only when their declared result metadata makes that mapping explicit; strict predicates that must distinguish them expose the state through a companion function or structured result. No implicit string-to-number, boolean-to-int, float-to-int truncation or lossy integer narrowing occurs in strict mode. Preserve arbitrary numeric lexemes in approved evidence; values beyond supported precision are explicitly flagged for promotion/export. Detect duplicate keys before a lossy map decode; retain permitted original bytes and mark the optimized field ambiguous until a registered policy resolves it. Accept other path dialects only behind an explicit version. Example **platform SQL** for a promoted typed column or portable getter:

```sql
SELECT trace_id, status
FROM trajectory.events
WHERE tool_name = $1
  AND event_time >= $2
  AND agent_json_i64(attributes, '$.tool_result.exit_code') <> 0
```

`agent_json_i64` is a proposed gateway/UDF contract. Register a pushdown only when the literal, target type, coercion, validity and missing/null behavior are equivalent on the pinned runtime. Lance's documented `json_get_int` behavior includes conversions that are not equivalent to this strict contract, so name or return-type similarity is not evidence of pushdown safety. Otherwise use a shared Rust Arrow kernel and an exact residual predicate, or the validated promoted column on covered segments with fallback elsewhere. An index MUST declare its extraction version and coverage of non-value states; uncovered ambiguous/overflowing rows are scanned or cause a declared error, never silently omitted. `EXPLAIN` reports the chosen path, segment/validity coverage, residual checks and cost. Register every extraction version, backfill and shadow index, including tokenizer, positions, stop words and allowed fields for full text. Test projection and filter against the reference evaluator, including duplicate keys, overflows, conflicting types, repetitive structured JSON and multilingual payloads. [Lance JSON guide](https://lance.org/guide/json/) · [DataFusion integration](https://lance.org/integrations/datafusion/)

##### Run previews and snapshot-aware caching

The default list response is metadata-only. Clients may select authorized UTF-8 text previews of inputs, outputs or errors. Each preview records field ID, visible run revision, truncation flag and applied byte cap. Bound each field (64 KiB is a candidate maximum), the whole page and total tree response. Return a cursor or an explicit omitted-projection indicator when a budget is reached. Fetch the authorized original object or range on demand. Exact content predicates must see all eligible text, including matches beyond any preview. An audio/video trace can return media metadata or an authorized transcript preview without loading the media asset.

The MVP must implement a snapshot-aware cache on the run/preview read path. A deployment may use the cache to accelerate the same API. Resolve by project, typed run/trace ID, policy domain and pinned version. A latest-only entry cannot answer an earlier cut unless equivalence is proven. On eviction, transfer, policy change or missing proof, route to the authoritative pinned reader. Apply visible revisions, deletion and access before producing the result. Measure projected bytes as well as avoided blob reads. Apply the winning revision even when it lowers an exact cost or token count. Use the same predecessor and same-revision conflict rules as the authoritative reducer.

**Acceptance · Query, G3.** Compare metadata-only, preview and full-body requests separately. Include giant trees, revoked fields, a revision after the cut and a phrase appearing only after byte 65,536. Require correct historical rows and full-field matches. Report response bytes, blob GETs, and first-page and whole-tree latency separately.

**MVP acceptance · E11.** Warm the cache with cost 10 at a pinned release. Commit a valid correction to 6 in the same currency and scale. Read both releases before and after forced eviction. The older read must return 10 and the newer read 6 each time. Compare both with the pinned authoritative query and record hits, evictions and fallbacks to demonstrate that both paths executed.


#### 5.1 Sizing text, voice and video traces

Use 2,000 decimal bytes as the **assumed mean serialized metadata size** for the existing workload. Actual prompt text, tool arguments, outputs and transcripts may exceed it even for text-only agents. For each event class, measure its count, fraction of traffic, mean, P50/P95/P99 and maximum serialized size at the named boundary. Record inline bytes, externalized bytes, batch framing, compression and observed physical write amplification separately. Estimate aggregate bandwidth from the weighted mean. Use tails and bursts to size request limits, buffers and tenant quotas.

| Example workload | Accounting assumption | Calculated logical volume |
|---|---|---|
| Metadata baseline | 100,000 events/s × 2,000 bytes/event | 200 MB/s, or 17.28 TB/day before distinct blobs |
| Compressed speech | One minute at 20 kbit/s Opus | 150 kB per captured stream-minute |
| Uncompressed audio | One minute of 16 kHz mono, 16-bit PCM | 1.92 MB per captured stream-minute |
| Encoded video | One minute at an illustrative 5 Mbit/s | 37.5 MB per captured stream-minute. At 320 continuously captured streams this adds 200 MB/s. |

The media examples use decimal units and exclude container and transport overhead. Track each audio direction or video track that is captured. For a steady workload, metadata bytes/s = sum of event rate × mean inline bytes for each event class. Distinct media bytes/s = sum of concurrent streams × recorded-time fraction × average encoded bitrate / 8 for each track class. Measure variable-bitrate peaks with real clips. Apply each class's retention, replication and overhead to its own volume. An authorized reference to pre-existing customer storage consumes metadata in our platform. Count the bytes under managed retention if the platform takes ownership of a copy. [Opus bitrate examples, RFC 6716 §2.1.1](https://www.rfc-editor.org/rfc/rfc6716#section-2.1.1)

**A recording can support many events.** For a 60-second call, the transcriber and evaluator can each reference seconds 12–18 of the same recording. Extend the governed payload reference with a track ID and half-open media-time interval. Keep the immutable generation, byte length and digest on the object or segment descriptor. The segment manifest maps time to the encoded segments. Time offsets need not equal byte offsets. Charge the two references to their event rows and count the distinct stored media once within its authorized retention scope. Opening a trace header fetches zero media bytes. Fetch segments on an authorized request and apply revocation and deletion to every referencing view.

**What a receipt covers.** A metadata-only event can acknowledge that capture was disabled or that an external reference was observed. Store that observation as an external locator with a capture disposition. A governed payload reference that promises replay requires a verified durable dependency under ACK-01. A committed segment receipt covers the verified immutable segment and its event after catalog registration. For live streams, record stream ID, track, segment sequence, time interval, digest and capture disposition. A final manifest identifies the expected segment range and actual gaps. Report a recording as complete only when every promised segment is verified and the manifest is committed. Retransmission of the same scoped segment and digest reuses its identity. A conflicting digest is a conflict. An interrupted upload must remain distinguishable from a completed recording.

**Qualification.** Replay representative text/tool traces with large outputs, voice sessions, and concurrent variable-bitrate video. Include metadata-only capture, two events referencing one excerpt, an interrupted final segment and an expired or revoked reference. Report accepted events/s, distinct media MB/s, total bytes by tier, and separate latency distributions for metadata ACK, upload-to-segment receipt, recording completion and ACK-to-trace visibility. Reconcile event counts, object digests and final-manifest completeness with the independent producer fixture.

**MVP implementation and acceptance · E13.** Implement content-defined chunking with FastCDC for repeated prompt/tool payloads and keep a compressed whole-payload implementation for comparison. Persist an ordered, versioned manifest of durable chunk references, lengths and a full-payload digest. Scope deduplication to the authorized tenant, policy and erasure/key domain. Protect all promised generations before ACK. Compaction must preserve pinned reads and retrieve the original bytes by manifest.

Run both layouts on the same repetitive and low-reuse corpora, with the same compression settings, durability and authorization. Compare reconstructed bytes with the producer input before and after compaction. Erase one subject while holding another subject whose payload has an identical prefix. The held payload must remain readable and the erased one inaccessible, including on an older pinned read. Record stored bytes (including manifests), fetched bytes, request counts, CPU, ACK and reconstruction latency per corpus. Publish the measured trade-off and chosen default. The MVP must exercise both implementations regardless of which one wins the comparison.

#### 5.2 Resuming compaction and shadow index builds

Agent Trace schedules a Lance maintenance job against pinned inputs and supplies the source cut, resource budget and retention constraints. Lance owns the physical work and exposes a stable job ID, progress and resulting table version. Its work manifest binds the immutable input manifest, algorithm/configuration digest, authorization class and target generation. It contains disjoint fragment ranges or index partitions, estimated input/output bytes, a per-unit retry ceiling, and a bounded merge tree when the index requires a global merge. Record the expected source row-address domain and rewrite/remap information. The scheduler admits a generation only when its temporary-space budget covers the largest active unit set, merge outputs and pinned old versions. Index types without restartable units or a proven bounded rebuild envelope remain ineligible for the claimed large-scale profile.

| Durable record | Worker and coordinator contract |
|---|---|
| Unit identity and attempt | Key by job, stage, unit and immutable inputs. Claim with a lease epoch. Stage output under a unique attempt and write a checksummed manifest with row counts, key/range or posting coverage, and input digests. |
| Completed unit | Lance durably selects the winning unit attempt under its fence and records its manifest and byte counters. On recovery verify completed manifests, reuse them and reissue only missing, corrupt or unfinished units. Record invalidated work explicitly. Output staged before an unknown commit is resolved by unit ID. |
| Final merge and catch-up | Checkpoint merge stages with bounded fan-in and bounded input per retryable unit. A shadow index applies newer change ranges idempotently and records its exclusive next batch. Verify contiguous coverage, row-ID remaps, delete masks and equality against a scan before alias activation. |
| Activation and cleanup | Lance commits the new table version with its compatible index generation. The release catalog atomically publishes that version subject to the source and predecessor checks. A competing compaction that changes a dependency requires a verified remap or explicit replan of the affected units. Retain old generations for existing pins. Collect abandoned stages through the existing permit protocol. |

**G3/G5 fixture.** Run a many-fragment rewrite and a shadow index build while ingest and old snapshot pages continue. Kill a worker halfway through the job, after a unit is staged, after its completion commit and during final merge. Restart on another node. Record completed unit IDs reused, bytes recomputed, catch-up lag, peak staging bytes and cleanup time. For a single injected crash on immutable healthy inputs, recomputation is bounded by the sum of the declared input-byte ceilings of unfinished units on that worker, including any active merge units. Report integrity rechecks separately. Verify ordered old pages, the new row multiset and index coverage against an independent scan. Block scale qualification if one such failure forces a full-table restart.

##### Recovery of index builders

Record the builder and configuration digests, immutable input generation, row-address domain, deterministic or versioned merge procedure, reusable unit format, checksum and repeatable input-byte ceiling for each index type. Qualify intermediate and final merge units separately. A monolithic builder declares its full required restart budget. An HNSW graph needs its own reproducible membership, recall and deletion checks. An exact JSON posting index must match the independent same-leaf evaluator. Keep old generations reachable while their readers hold a pin.

**Acceptance · Storage and indexing, G3/G5.** Kill a worker during build, after staging, after the unit commit and during final merge. Verify completed units can be reused, recomputation fits the declared bound, new search results equal the reference for the specified predicate or recall contract, and old pinned pages remain readable through activation.


### 6. Continuous computation and reconciliation

Every continuous query binds a portable **semantic bundle**: explicit SQL definition and columns, input/output schemas, query generation, UDF and extraction versions, event-time/window/join semantics, null and decimal behavior, output key, state schema and dependency-graph version. Bounded workers, repair jobs and any future enabled Arroyo engine MUST pass identical golden fixtures for that bundle. An executor may implement only an advertised subset, but may not silently change semantics.

The fast normalizer consumes the journal directly, independently of the raw SQL writer. It publishes `event_changes` as ordered insert/retract/replace facts with a gap-free frontier and source positions. Streaming source splits tail these releases and restore by logical positions. Start with immutable logical inserts for common window plans. If an engine operator cannot consume signed changes, route affected keys to repair and publish its coverage; do not feed a replacement into an append-only `COUNT(*)`. Persist enough before/after information to mark **both** the old and new windows/groups dirty when a correction changes event time or grouping keys.

- **Watermark.** Proposed policy per active split is `max_valid_event_time_seen − configured_delay`. The operator watermark is the monotone minimum over active inputs; record idleness decisions at a durable source position. Reactivated older events enter late processing. Future-skewed timestamps cannot advance the watermark beyond a configured clock-skew bound. Verify the deployed engine implements this policy or compute/emit admissible controls at the source adapter. The window kind, allowed lateness, join time bound and eviction TTL are versioned query parameters. `closed` means that the watermark passed the window bound; it does not mean that the value is immutable or fully reconciled.
- **Initial committed bounded path.** For each advertised bounded plan, persist an intent with fixed input intervals, predecessor state/output roots and semantic-bundle digest. Apply insert/retract facts to keyed state or recompute a bounded affected-key set from pinned inputs. Stage output deltas and recoverable state, then publish both through the ordinary release protocol. Early/updating microbatches may expose committed early/updating values; final-only plans declare their emission delay. Non-invertible aggregates require retained bounded contributions or affected-key recomputation. This path is the initial SQL-visible committed implementation and does not depend on Arroyo's internal checkpoint hooks.
- **Fast results.** For designated live metrics produce keyed early/updating results. Suggested ten-second budget is 2 s for normalization, 3 s for trigger/compute, 3 s for checkpoint/publication and 2 s headroom; measure end-to-end P95 directly. Percentiles do not add. A published early aggregate is a committed result at its cut whose analytical value may change at a later cut. A preliminary WebSocket delivery has a distinct consistency label and cannot satisfy a committed query. Its metadata identifies the owner, input cut, watermark and `reconciled_cut`.
- **Optional Arroyo checkpoint coupling.** At barrier `K`, stage sealed changes keyed by `(pipeline_generation, K, output_partition)` plus expected input vector and digests. Each task reports its durable stage reference. Coordinator records a prepared checkpoint only when all required task refs and recoverable engine state exist. A recoverable completion decision binds that checkpoint to exactly one catalog release; publish only after engine state for `K` can be restored and output-arbitration preconditions pass. On restart inspect the catalog and durable engine checkpoint together. If `K` is complete and unpublished, finish publication from the recorded parts. If engine state lags the catalog, restore the preceding state and replay, suppressing already published transitions by stable cut/change ID. Advance committed subscriber positions only after publication. Until this matrix, controller-loss behavior, memory/state caps and upgrades pass, Arroyo output is shadow or explicitly preliminary/non-authoritative. If the pinned engine lacks required hooks, retain the bounded committed path or use a durable keyed change-log bridge; do not make an Arroyo fork the default dependency.

#### Output arbitration and repair ownership

The authoritative output key is `K = (query_generation, group_key, window_bounds)`; non-windowed keyed results use the declared output-key bounds. Arbitration state is partitioned by output key/hash within its release domain and contains at least:

```text
owner: FAST | REPAIR
repair_epoch: monotonically increasing per K
revision: catalog-assigned monotonically increasing visible revision
authoritative_cut: complete normalized input vector for the visible value
absorbed_repair_epoch: repair epochs proven included in a fast base
value_digest and semantic_bundle_digest
```

`window_fast` stores fast bases, `window_repair` stores authoritative repair values and `window_current` is the governed read resolution over those roots plus arbitration state. A fast publication is valid only while `owner = FAST` and its expected repair epoch and predecessor revision still match. It is staged and published with those preconditions in one transaction; a stale fast attempt remains invisible.

A repair uses this protocol:

1. Persist a repair intent, normalized dirty cut and dirty dependency set. Atomically change `FAST → REPAIR`, increment `repair_epoch` and fence subsequent fast publication for `K`. The dispatcher records each later change against that epoch; the repair must cover every earlier/in-flight change it replaces. If routing or coverage is uncertain, conservatively include the affected range. If the key is already repair-owned, retain that owner and serialize the new repair against the current epoch.
2. Select a pinned normalized release whose coverage includes every change assigned to the repair. Recompute the complete value using the semantic bundle and batch oracle semantics. Publish the replacement or tombstone with the repair epoch, authoritative cut and a new catalog revision. A timeout resolves the operation token before retry.
3. While `owner = REPAIR`, route **all** later changes affecting `K` to the authoritative repair queue. Fast execution may continue as a shadow, but cannot publish an authoritative value merely because its source positions advance. This prevents both stale-fast overwrite and omission of events newer than the repair.
4. Hand back only at an aligned cut `H`: recompute and verify a base value from canonical inputs through `H`, including all repairs and queued changes; ensure the fast executor's state at `H` contains equivalent effects or rebuild/fence that state; publish the base with `absorbed_repair_epoch`; atomically switch `REPAIR → FAST`, route changes after `H` to fast and retire the overlay. If the existing Arroyo state cannot be repaired or rebuilt, keep the key repair-owned.

Repair ownership never expires by wall-clock timeout. A failed worker is replaced through fencing, but ownership and dirty state remain durable. A repair storm is bounded by per-tenant dirty-key, compute and publication quotas plus backpressure; it cannot silently drop invalidations.

#### Transitive invalidation and reconciliation

The dependency graph maps a normalized change to every affected query instance, old/new group and window, both sides of bounded joins and every downstream continuous output. A changed upstream value creates downstream repair work; an append-only downstream aggregate MUST NOT consume a replacement as a new insertion. Cycles not supported by the declared bounded plan are rejected. Conservative over-invalidation is allowed, but coverage is recorded.

`reconciled_cut` is the published normalized source-position vector through which the output has been compared with, or deterministically recomputed to equal, the batch oracle under the same semantic bundle. A new vector is advertised only when it dominates the previous reconciled coverage; incomparable multi-source cuts remain separate or wait for a dominating release rather than being collapsed into a scalar timestamp. Reconciliation coverage is related to, but not inferred from, source position or watermark. A scheduled range audit detects lost invalidations and advances reconciliation only after exact parity. Track maximum correction lag, dirty-key age, repair-owned keys and difference from batch. Proposed P95 repair remains within 15 minutes for the specified bounded late-event workload, measured from late-event ACK.

##### Cross-query invalidation and output-domain placement

The atomic-publication domain closure in §4 applies to **one output relation**: the legs, arbitration pages, state and output roots, applied-change IDs and input coverage of a single query generation. v0.11 also listed applied downstream invalidations in that write set. Read literally, a correction to query A that dirties a dependent query B in another release domain always crosses domains and must be rejected or replanned, which would make chained queries unusable. v0.12 separates the two obligations.

- **Within one output relation.** All writes of one logical generation close in one serializable release domain, as before. By default the output arbitration state of a query generation lives in exactly one release domain. A plan may partition a high-cardinality output across domains only on **movement-invariant keys**: columns that no admitted correction can change for an existing fact, such as tenant and project. Window bounds and correctable grouping columns MUST NOT contribute to domain placement. The plan declares its placement key and `EXPLAIN CONTINUOUS` reports it. A correction that would still move a contribution across output domains is a planning defect: fence the key under repair ownership, count it in `cross_domain_replan_total` and replan at a sealed aligned checkpoint.
- **Across output relations.** The upstream publication transaction writes, in its own domain, one durable **invalidation outbox** record per affected downstream query instance and key range, keyed by `(upstream_commit_id, downstream_query_generation, key_range)`. That record is part of the upstream write set. The downstream domain consumes it idempotently into its `repair_dependency` inbox and moves the affected keys to `REPAIR` in its own transaction. Delivery is at least once and deduplicated by the outbox key.
- **Read consistency.** A downstream output advertises an upstream dependency vector. It MUST NOT advertise coverage of an upstream release, or advance `reconciled_cut` over it, until every outbox record of that release addressed to it has been applied. A statement that binds both relations at one named release or cut therefore sees either the pre-correction pair or the post-correction pair. A reader that asks only for the downstream relation sees an explicit, older dependency vector while the inbox drains.
- **Bounds.** Outbox depth, oldest unapplied record and per-tenant fan-out are quota-controlled and monitored with the OPS-01 repair metrics. A stalled downstream domain delays its own reconciliation. It does not block the upstream publication.

**Acceptance · Streaming, G2.** Chain two continuous queries in different release domains. Correct an upstream event so that it changes both an upstream window and a downstream group. Crash after the upstream commit and before downstream consumption, then deliver the outbox record twice. Verify one downstream repair, no downstream value that claims coverage of the upstream release before the repair is visible, same-cut batch parity for a statement binding both relations, and zero cross-domain replans for a plan placed on movement-invariant keys. Repeat with a deliberately misplaced plan and verify that the affected key is fenced and counted, never published in two commits.

**Subscriptions.** Deliver at least once with `(stream_epoch, position, key, revision, op, input_cut, watermark, reconciled_cut, repair_epoch, status)`. Clients resume at the last durable position, discard repeated revisions and apply deletes. Non-authoritative shadow output is never sent on a committed subscription. An expired cursor returns `RESET_REQUIRED` and a current authorized snapshot boundary. If a subscriber requests a snapshot then a tail, atomically bind the starting cursor to that snapshot's committed changelog and arbitration position. Apply per-consumer backpressure without stalling ingestion.

For example, an error for 10:03 arrives at 11:00 after the 10:00–10:05 group showed 12 calls and 1 failure. When it denotes an additional distinct invocation, repair publishes 13 and 2. When it corrects one existing invocation from success to failure, repair publishes 12 and 2. Another delivery produces no further increment. If another valid invocation arrives while the key is repair-owned, the repair path incorporates it before the next visible revision; a concurrent fast result cannot overwrite the repair. A batch query against the same authoritative cut produces the same values.

##### Aggregate corrections on the bounded Rust worker

The native Rust worker owns first-release committed streaming. A versioned query may publish exact additive changes inside the existing fenced release/arbitration protocol. Each logical change has a stable ID derived from query generation, source identity and revision transition, output key/window and operation leg. Atomically record the applied change IDs, state/output roots and input coverage. On window or key movement, a single published generation exposes the old-key retraction and new-key insertion together. Its publication write set includes both output legs, every affected arbitration page and owner/epoch precondition, state and output roots, applied-change IDs, input coverage, applied downstream invalidations and required dependency updates (for another output relation, the invalidation outbox record defined above). All of those writes MUST close in one serializable release domain and one publication transaction. If old and new keys hash into different domains, reject or replan before processing, or colocate them at a sealed aligned checkpoint; independent commits are forbidden even when each individual commit succeeds. Replaying an already committed change is a no-op. For multi-input work, retain aligned source vectors and ownership epochs.

| Aggregate | Correction contract |
|---|---|
| COUNT and exact SUM | Retract the previous contribution, insert the new contribution and partition monetary sums by currency and declared decimal scale. |
| Error rate | Maintain error and eligible counts on the same cut and population. Calculate the quotient at read time with the registered empty-population rule. |
| MIN and MAX | Retain counted candidates or recompute from pinned contributions after the last copy of an extremum is removed. |
| Quantiles | Implement signed latency-bucket updates for retained contributions with an identical mapping version, unit, relative accuracy and zero-bucket rule. Merge compatible sketches for disjoint inputs. A retraction requiring a DDSketch rebuild publishes a fenced replacement generation and its source vector. Apply each later eligible sample once. Verify exact population size and the configured numerical tolerance. |
| Other UDFs and expired contribution history | Use the existing fenced repair path from pinned evidence, including downstream invalidation and verified handback. Publish reconciliation state when history or dependencies are insufficient. |

A lost reply or repeated correction from 10 to 25 must still produce 25. A late sample racing a rebuilt sketch is assigned to exactly one covered interval. [DDSketch reference merge](https://github.com/DataDog/sketches-go/blob/master/ddsketch/ddsketch.go)

**Acceptance · Streaming, G2.** Duplicate a correction from 10 to 25, move an event between windows, delete the last minimum and race a sketch rebuild with a new event. Repeat after contribution-history expiry. Verify exact counts, per-currency sums and extrema against batch truth at the same cut. Test quantiles within the declared numerical error and verify population size exactly. Force old and new keys onto different arbitration pages, crash after only one side is staged, and verify that no intermediate generation is visible and replay applies both legs exactly once.


**MVP implementation and acceptance · E12.** Retain the prior observation's bucket, window and revision. Subtract that contribution and add its replacement under the publication and idempotency rules above. Reject a candidate generation with a negative final bucket or a population mismatch. Use the fenced rebuild from pinned samples when histories expire or bucket mappings differ. Compare duplicate delivery, cross-window moves, restart during publication, missing history and incompatible mappings with an independent recomputation at the same cut. Require exact counts, the declared empty-population result and quantiles within the registered error bound. Benchmark the signed path against rebuilding on identical corrections and report observed time and state size.

#### 6.1 User-defined validation and normalization

Expose `trajectory.validation_input` as a governed, versioned relation of admitted, safely decoded event projections. It supplies tenant/project, scoped event key and revision, event kind/time, strict analytical attributes, producer provenance, and source cut. The worker reads keyed changes internally. User SQL sees the current row at its cut. Malformed or restricted wire frames follow their existing capture and quarantine policy. A user job can produce derived facts and validation outcomes. It has no write access to receipt registration, raw evidence or the platform identity reducer.

The following public definition validates a tool exit code. `agent_json_i64_state` reports the state returned by the strict signed-integer kernel. `agent_json_i64` returns the integer for a valid value and SQL NULL for non-value states in this signature. The companion state preserves the reason, including absent, type error and overflow.

```sql
CREATE CONTINUOUS QUERY ops.tool_exit_checked
WITH (key = 'tenant_id,project_id,event_key', change_mode = 'replace')
AS SELECT tenant_id, project_id, event_key, event_revision,
          agent_json_i64(attributes, '$.tool_result.exit_code') AS exit_code,
          agent_json_i64_state(attributes, '$.tool_result.exit_code') AS value_state
FROM trajectory.validation_input
WHERE event_kind = 'tool_result';

CREATE VIEW ops.tool_exit_valid AS
SELECT tenant_id, project_id, event_key, event_revision, exit_code
FROM ops.tool_exit_checked WHERE value_state = 'valid';

CREATE VIEW ops.tool_exit_invalid AS
SELECT tenant_id, project_id, event_key, event_revision, value_state AS reason
FROM ops.tool_exit_checked WHERE value_state <> 'valid';
```

The two views share one immutable result release, current permissions and one logical key. A valid correction atomically moves the key from invalid to valid at the new release. Superseded versions remain addressable under retention. A retraction removes the current result from both views. For row-local jobs the worker keeps only bounded in-flight batches and uses versioned output/durable key lookup for replacement, so a long-lived key does not require unbounded streaming memory.

**G2 fixture.** Send one valid integer, one quoted integer, one absent path and a scoped retransmission of the valid event. At the first release expect one valid row and two reason-coded invalid rows. Deliver a late higher revision correcting the quoted integer. After reconciliation expect two valid rows and one invalid row; the earlier release still has its original distribution for authorized readers. Crash after staging, replay, and compare keys, revisions, reasons, subscription retractions/replacements and raw receipt digests to the independent same-cut batch oracle.

##### Validity codes in SQL and Arrow

For strict JSON getters, the v1 Arrow state field is a non-null `UInt8` with registry metadata identifying `trajectory.json_validity.v1`. Codes 0–6 map in order to `valid`, `absent`, `json_null`, `type_error`, `duplicate_key_ambiguous`, `numeric_overflow`, and `invalid_encoding`. The companion SQL state function returns the corresponding string. The scalar getter yields a value only for `valid` and SQL NULL otherwise. An unknown code or incompatible registry version fails schema binding. Valid and invalid views share a single published generation, input cut and policy. A replacement or retraction updates both memberships atomically, leaving retained historical releases reproducible.

**Acceptance · Streaming, G2.** Ingest an integer, a quoted integer, a missing value and a retry. Expect one valid and two invalid keys. Correct the quoted value and expect two valid and one invalid. Crash after staging, replay, and check the original release, subscription changes and raw evidence digests against a batch evaluation.


### 7. SQL, trace reads and exports

| Entry point | Request and result contract |
|---|---|
| OTLP and native intake | Standard OTLP exports; native `AppendEvents` with source token, schema and optional producer idempotency keys. `GetReceipt` returns accepted coordinates or per-item disposition for authorized native callers. Blob upload finalization verifies immutable generation and digest. |
| Flight SQL / query jobs | `SELECT` without a snapshot prefix pins a sealed release. Qualified statements can explicitly request a receipt cut. `GetFlightInfo`/`DoGet` carry issued result tickets; an associated API supplies async status, cancellation and progress where client capabilities differ. Result metadata contains release ID, selected table versions, schema fingerprints, source vector, watermark and `reconciled_cut` if applicable, execution profile, output owner/repair epoch where relevant, policy epoch and partial/approximate flags. |
| Trace | `GetTrace(project, trace_id, as_of?, page_size, cursor?)` and `GetDescendants(..., max_depth, max_nodes)`. Return completeness, cycle/orphan indicators, scoped links and signed cursor bound to tenant, principal/policy, release, ordering version, projection and last stable key. Enforce row and byte caps; fetch bodies through a distinct authorized path. |
| Observability | Projected run/trace/thread list and retrieve, scoped search, thread messages, stats, user activity, feedback, experiments and saved views. Part III defines Q01–Q15, including optional semantic search, and Q16 for the framework investigation workflow. |
| Optional WebSocket and MCP APIs | `PRELIMINARY_STREAM` exposes sequenced trace updates and committed barriers. `MCP` dispatches the Q16 tool family through the same authorized query/export paths. Each capability is discoverable independently. |
| Continuous queries | `CreateContinuousQuery`, `Explain`, `Pause`, `Resume`, `ReplaceGeneration`, `GetReconciliationStatus` and `Subscribe`; public DDL lowers to those operations. Record semantic-bundle/operator/state versions, executor profile, arbitration state and capability results. An unrestricted stream sort or an unwindowed unbounded join is rejected during validation. |
| Datasets | `CreateDataset`, `GetDatasetManifest`, `ExportDataset`, `GetExportReceipt`. Return immutable dataset ID, membership, lineage, sizes/checksums and current availability. Long jobs are cancellable and retryable by idempotency token. |

**Planner and workers.** Resolve a signed scoped catalog view before optimization. Apply tenant, principal, purpose and field policy before search ranking, limit and aggregation. Prevent cross-tenant or cross-principal leaks in counts, snippets and cached pages. Executors receive a short-lived capability for only selected objects and validate plan version, authorization/policy fingerprint, policy epoch and UDF digests. Because an object capability does not enforce column-level authorization, either trusted workers apply authorized projections before user-controlled execution or differently classified fields are physically separated. Deny direct arbitrary object-store access, external-table DDL and unapproved table functions to user SQL. Use Arrow `RecordBatch` internally and stream results; avoid row conversion for metadata scans. Group pruned segment scans into a bounded number of work units and implement a multi-segment `TableProvider`; building one SQL `UNION` node per historical file will defeat the planning gate.

**Distributed execution gate.** Encode a versioned scan descriptor containing release ID, segment subset, projection, logical predicate, authorization/policy fingerprint and UDF IDs in the Ballista extension codec. Executors validate the descriptor, reopen exact Lance versions, implement exact residual predicates and return bounded Arrow batches. Every custom scan or interior operator carrying per-partition segment/state data MUST implement the scheduler's required partition-slice restriction mechanism, or be wrapped by a registered resolver, so split stages cannot read the wrong partition or duplicate data. Force low `max_partitions_per_task`, uneven/empty partitions and split-stage retries in tests. Gate distributed joins on stable hash/null semantics, per-stage spill quotas, cancellation, lost-shuffle retry and exact row-multiset/aggregate/order comparison with single-node DataFusion. Until then permit only single-node joins plus independently verified shard-parallel scans, mathematically valid partial aggregates and export jobs. Keep arbitrary cross-shard joins unavailable and the corresponding BAT capability unadvertised until the gate passes. [Ballista architecture](https://datafusion.apache.org/ballista/contributors-guide/architecture.html) · [Ballista extensions](https://datafusion.apache.org/ballista/user-guide/extending-components.html)

**Index and replica routing.** Exact search reads a complete compatible index or merges indexed candidates with exact results from uncovered segments using identical semantics, then filters revocations. JSON routing also proves extraction-validity coverage or evaluates the residual kernel over ambiguous/overflowing rows. A lagging replica cannot satisfy an exact-snapshot query unless it proves coverage of that exact cut, including deletions and continuous-output arbitration state where applicable. Route to canonical storage on mismatch. Allow approximate ANN only on an explicit mode with embedding version, distance metric, coverage and validation against exact recall@k. DWS/ClickHouse publication records source release, physical versions, schema and transformation, watermark, batch ID and delete frontier. A stale route must not silently serve a stale answer. Gate DWS on DWS-01–12, including cold execution, simultaneous publication and deterministic exit/rebuild.

**Training export.** Pin the input graph and authorized evidence, reconstruct effective context (including replacements and continuations), resolve label valid/observed times as of the dataset cutoff, apply a versioned eligibility and split policy, and sort by stable sample key. Each supervised target maps to one model call. Apply the selected ATIF version's absent-field defaults; avoid `WHERE is_copied_context = FALSE` on an unnormalized nullable flag. Unknown call boundaries remain in diagnostics. Validate completion-only token/logprob/mask alignment against the named representation; a missing policy distribution is not a sequence of zeros. Persist tool schema, tokenizer, policy model, evaluator, dedupe and transform digests. Write checksummed shards in the selected Parquet, Vortex or Arrow IPC format, or emit ATIF documents through the trajectory adapter. Atomically publish the resolved representation manifest under §7.1. Snapshot ID, allowed source release and content hash make re-exports auditable. Detect leakage through shared trajectory/continuation and task-family groups across train/test, and hold out diagnostic benchmarks. [Harbor ATIF](https://github.com/harbor-framework/harbor/blob/main/rfcs/0001-trajectory-format.md)

#### 7.1 Choosing a file format for a dataset export

**Decision.** The default columnar dataset shard is Parquet. A deployment may also advertise Vortex after qualifying its writer and the readers it intends to support. The caller chooses a format per export. Both writers receive the same bounded stream of authorized Arrow record batches from a pinned release.

| Boundary | Proposed implementation | What the choice controls |
|---|---|---|
| Live ingestion and trace retrieval | Receipt journal, versioned Lance tables, Lance indexes and DataFusion | Run lookup, trace replay, full-text search and pinned pages read the authorized Lance release. Flight SQL streams Arrow query results. These requests require no Parquet or Vortex conversion. |
| Dataset delivery | `trajectory-export` selects Parquet, Vortex, Arrow IPC or ATIF | Parquet and Vortex encode the same columnar dataset contract. Arrow IPC is another columnar delivery option. ATIF has its own trajectory mapping, defaults and validation. |
| SQL over an exported snapshot | DataFusion uses a Parquet reader or the optional `vortex-datafusion` provider | Register only the shard versions authorized by the published export manifest. Apply current policy and residual predicates. Directory discovery alone can include staged, superseded or unrelated objects. |
| Alternative primary storage | Separate Iceberg/Parquet evaluation in Part II §2 | This is a deployment architecture decision. Selecting a Vortex export makes no change to the journal, Lance fragments, trace indexes, release publication or the Iceberg trial. |

**Why Vortex is a candidate.** Vortex is an Apache-2.0 columnar file format. Its Rust DataFusion integration documents reading and writing external Vortex tables, supported filter and projection pushdown, and residual evaluation. Lance specifies its own fragment data files and table-level manifests. LangChain reports using DataFusion and the Vortex toolkit in SmithDB, including custom storage layouts for its search workload. Those customizations require their own implementation and evaluation. [Vortex](https://vortex.dev/) · [Vortex and DataFusion](https://docs.vortex.dev/developer-guide/integrations/datafusion) · [Lance table specification](https://lance.org/format/table/) · [SmithDB architecture](https://www.langchain.com/blog/introducing-smithdb) · [SmithDB index design](https://www.langchain.com/blog/full-text-search-in-smithdb-designing-an-inverted-index-for-object-storage)

**Job contract.** The following is a proposed framework request, illustrated with the release used in the presentations. An omitted `file_format` resolves to the Parquet default for a columnar export. A Vortex request names a reader profile approved by the deployment. Return `UNSUPPORTED_EXPORT_FORMAT` or `INCOMPATIBLE_READER_PROFILE` before creating files if the requested combination is unavailable. The API reports the resolved format and edition. A request for ATIF selects its document mapping explicitly.

```json
{
  "source_release": "R43",
  "dataset": "support-retries",
  "transform": "sft-v2",
  "file_format": "vortex",
  "reader_profile": "training-rust"
}
```

**Write and publish.** Pin membership, policy, ordered sample IDs, Arrow schema and transform once. Stream those rows to the chosen sink in bounded batches. Resolve the concrete encoder version, compression settings, Vortex edition and required plugins from the approved profile before writing. Stage immutable shards, close each writer, read back with a supported consumer, then publish one representation manifest through the existing release protocol. Bind the job token to the logical input and resolved format/options. A retry with identical intent recovers the published result. A deliberate format change creates a distinct representation of the same authorized logical dataset.

**Manifest and reads.** Store source release, schema fingerprint, transform and split versions, logical dataset digest, representation ID, file format, writer build, encoding options and reader profile. For Vortex include the selected edition and required encodings. For every shard record its ordered sample range, row count, byte length, immutable object version and byte checksum. Use a versioned canonical typed-value digest over ordered samples to compare equivalent Parquet and Vortex outputs. Byte checksums verify each physical representation. File readers follow the manifest of the requested representation and recheck current authorization. Lineage and purge inventories include every representation and its managed copies.

**Qualification and rollout.**

1. Compile and lock the candidate Rust writer and reader against Part IV §1's Arrow/DataFusion family. Compare the dependency tree, then write and reopen a representative batch. If the plugin requires a conflicting major version, qualify an isolated export/readback worker over versioned Arrow IPC. Only advertise in-process SQL reads when their own provider build passes.
2. Test the intended consumer versions and a pinned Vortex edition with the exact production schema. Exercise timestamp units and time zones, fixed-size IDs, decimal precision and scale, nested and nullable lists/structs, null versus empty, token masks, large payload references, and extension fields. Preserve required metadata in a versioned mapping or reject an unsupported schema before publication. A consumer must implement the encodings actually used. [Vortex edition and reader compatibility](https://docs.vortex.dev/specs/versioning)
3. Encode the same R43 export both ways. Compare ordered sample IDs, typed values, logical digest and splits with an independent reference. Inject writer death before publish, a lost response after publish, a revoked subject, and an unsupported reader. Require complete-or-invisible publication and enforcement of current access and revocation for both representations.
4. Benchmark the same projections and predicates at matched correctness, cache state, compression settings recorded per format, and reader concurrency. Report export rows/s, peak memory, stored bytes, object requests and bytes read, plus cold/warm P95 for full scans, narrow scans and sparse sample fetches. Enable Vortex for a named consumer when it passes fidelity, operational and reader tests and meets an agreed workload budget. These tests are planned. No framework benchmark is claimed here.
5. Roll out by job or consumer. To roll back, direct new columnar jobs to Parquet and serve existing authorized exports with their recorded reader, or regenerate a new Parquet representation from the retained source release. Invalidate revoked representations under the existing governance rules.

**Cold serving experiment.** If cold trace analytics justify it, build a disposable Vortex projection of selected fields from a pinned Lance release. Shadow its DataFusion reads against Lance at the same source cut and policy epoch. Before routing a user query there, prove field and index coverage, revision and delete handling, exact results and pagination, freshness and cost. Route back to Lance whenever coverage or authorization evidence is insufficient. Primary-store replacement would require a separate design for snapshots, transactions, indexes, compaction and retention.

##### Shadow Vortex reads on hot run data

`VORTEX_SHADOW` extends the derived-format experiment to frequently read run columns. Build immutable Vortex segments from a pinned Lance release. Each manifest binds source versions, stable run IDs and row mapping, schema, revision and deletion coverage, policy epoch, writer/reader versions and indexes used. Shadow the same projected queries at equal retention, data age, cache mix and concurrency. A stale or unauthorized replica loses read eligibility. Dropping the projection must leave immediate authoritative Lance service available. Primary publication, retention and erasure continue to use the Lance release contract. External exports choose Parquet by default or independently qualified `VORTEX_EXPORT` for a named consumer.

**Acceptance · Storage and query G0/G3, exports G4.** Match ordered rows, null/decimal values, deleted and revised records, current access and old pages after compaction. Drop the shadow and verify immediate Lance fallback. Compare read p95, bytes, write amplification, duplicate storage and maintenance cost. For export, require independent consumer readback and logical digest equality.


#### 7.2 Public SQL contracts and the CORE join envelope

The Rust gateway owns the following language and lowers it to the selected engines. A deployment publishes its dialect revision, profiles, supported signatures, limits and rejection codes in `information_schema.trajectory_capabilities`. A Flight SQL client can inspect this view before preparing a statement. A named release binds **all** input relations and derived dependencies in the statement. Omitting a snapshot prefix selects one sealed release at query start. A named receipt cut or receipt-cut set binds the same statement-wide dependencies under the qualified live-read profile. Recheck current authorization when issuing tickets, resuming jobs and delivering pages.

| Operation | CORE batch | CORE continuous | Profile or restriction |
|---|---|---|---|
| Relational expressions | Typed projection, filters, CASE, grouping, COUNT, SUM, parameter binding and strict JSON getters | Row-local projection/validation, filters, bounded keyed aggregates, tumbling/hopping windows and time-bounded equijoins | Prepared scalar parameters use `$1`, `$2` and Arrow types. All engines use the registered null, time and decimal semantics. |
| Time, ordering and analytical windows | `AT RELEASE 'id' SELECT …`, deterministic ORDER BY, LIMIT, and `ROW_NUMBER() OVER (PARTITION BY … ORDER BY …)`. Large sorts use an admitted spill-capable async job. | Watermarks, TTL and keyed replacement. Unbounded global sorts and unbounded row-number windows return `UNBOUNDED_STATE`. | EXPLAIN identifies sort/spill limits, snapshot or watermark semantics and the execution profile. |
| Joins | Inner and left equijoins on compatible keys in one worker under the reference envelope below | A finite event-time inequality on both sides, key equality, TTL and an output key are required for the bounded two-stream join | A plan requiring a distributed batch shuffle needs DISTRIBUTED_JOIN. Unsupported join forms return `CAPABILITY_UNAVAILABLE`. |
| Explicit receipt-cut read | `AT RECEIPT_CUT 'C42' SELECT …` when the reader and all operands in one domain qualify | A continuous definition keeps its registered input vectors and generation rules | Capability, current policy and proof availability are checked before issuing a ticket. |
| Authorized multi-domain receipt-cut read | `AT RECEIPT_CUT_SET 'CS42' SELECT …` for an authorized multi-project statement whose operands all resolve to pinned domain cuts | Not a continuous-definition shortcut; each continuous input retains its own registered vectors and generation rules | `ReceiptCutSet/v1` supplies exact domain coverage. Every domain must pass capability, current-policy and proof checks; no partial exact answer. |
| Indexed search | Equality/range on approved typed fields. The minimum indexed fixture is `trajectory.runs.status = 'error'` under Part I §5. | Typed predicates and approved strict getters. Search-index access is a separately advertised operation. | OBSERVABILITY adds `agent_phrase(text, literal)`, `agent_contains_literal(text, literal)` on approved fields and scoped EXISTS via the public query contract. Optional vector SQL exposes `agent_vector_distance(vector, query_vector, metric)`. Distance expressions are exact under ordinary SELECT. Approximate top-K requires an explicitly advertised request mode and reports recall class, metric, model, coverage and K limits. |
| Continuous objects and datasets | Read a published continuous result with SELECT. `CREATE VIEW name AS SELECT …` registers an authorized, versioned projection against explicit columns. `CREATE DATASET SNAPSHOT name AS AT RELEASE 'id' SELECT …` creates a job. `SHOW DATASET name` returns lineage and status. | `CREATE CONTINUOUS QUERY name WITH (…) AS SELECT …` registers a definition. `PAUSE CONTINUOUS QUERY name` and `RESUME CONTINUOUS QUERY name` operate on its generation. | Dataset creation pins all dependent inputs and current access policy. Both DDLs require explicit output columns, current project authority and unique object identity. |
| Explain and catalogue | `EXPLAIN BATCH` followed by a batch statement lists release bindings, policies, selection, join distribution, estimated scan and spill. | `EXPLAIN CONTINUOUS` followed by a definition lists input key, windows, state bound, watermark, change mode and repair path. Explain has no write effects. | The gateway exposes approved administrative views for schemas, capabilities and jobs, each filtered to the caller. Missing features fail at bind time where determinable. |
| Functions | Registered, typed, deterministic Rust kernels and approved scalar SQL expressions over those kernels | The same portable functions after proving batch/stream equivalence | Arbitrary native code loading is disabled. Optional user-authored SQL functions must be validated and expanded by the registry. Optional WASM modules, including compiled Rust, need a pinned ABI, module digest, memory/fuel caps, no ambient clock, network or filesystem, and deterministic result tests. Unsupported language or signature returns `CAPABILITY_UNAVAILABLE`. |

##### Public receipt-cut SQL

`AT RECEIPT_CUT 'C42' SELECT …` is a gateway prefix. The literal is an opaque handle to a catalog-pinned `ReceiptCut/v2`. `AT RECEIPT_CUT_SET 'CS42' SELECT …` similarly names an immutable `ReceiptCutSet/v1` for authorized multi-project Q03 and other explicitly supported statements. A statement accepts at most one snapshot prefix. Omitting the prefix pins the current sealed release once. All joined relations, derived results, index coverage, page tickets and execution splits must resolve against that same descriptor or cut set. Every statement operand MUST resolve to an exact, non-overlapping set of authorized domain entries covering all requested projects; each physical scan split maps to exactly one domain entry. Missing, duplicate or ambiguous domain coverage fails binding. The handle conveys no read permission. `information_schema.trajectory_capabilities` reports support by operator, profile and dialect revision. Bind-time errors distinguish an unsupported operator from an expired pin, current access denial or missing visibility proof. A physical reader may fall back to an equivalent sealed materialization of each requested domain cut. If any domain cannot prove equivalence, the statement returns `CUT_UNAVAILABLE` rather than a partial exact answer. A client may inspect the resolved snapshots and all domain source vectors in result metadata and reuse the original ticket until expiry or revocation in any participating domain.

**Acceptance · Query, G2/G3.** Prepare a two-table query using one client. Reopen the next page with a second client after compaction and a writer move. Require identical ordered rows at the same cut. Revoke access between requests and require denial. For a two-project cut set, use unequal frontiers and revoke only the second project between pages; require the old cursor to fail and a fresh authorized query to establish a new set. A sealed-only client continues using its existing grammar.


**Client examples.** These statements specify gateway behavior for G2/G3. They introduce platform SQL extensions. Validate them end to end through Flight SQL before marking their capabilities available.

```sql
-- Prepare once. Bind project as Utf8 and the two time bounds as UTC timestamps.
AT RELEASE 'R42'
SELECT run_id, start_time
FROM trajectory.runs
WHERE project_id = $1 AND status = 'error'
  AND start_time >= $2 AND start_time < $3
ORDER BY start_time DESC NULLS LAST, run_id ASC, tenant_id ASC,
         project_id ASC, source_ns ASC, trace_id ASC
LIMIT 20;

EXPLAIN BATCH AT RELEASE 'R42'
SELECT run_id, ROW_NUMBER() OVER
  (PARTITION BY trace_id ORDER BY start_time, run_id) AS sequence_in_trace
FROM trajectory.runs
WHERE project_id = $1 AND start_time >= $2 AND start_time < $3;

-- OBSERVABILITY, restricted to the authorized text projection.
AT RELEASE 'R42'
SELECT run_id FROM trajectory.runs
WHERE project_id = $1 AND agent_phrase(output_text, 'quota exceeded')
ORDER BY run_id LIMIT 20;

CREATE DATASET SNAPSHOT ops.failed_runs AS AT RELEASE 'R42'
SELECT project_id, run_id, start_time FROM trajectory.runs
WHERE project_id = 'support' AND status = 'error';

EXPLAIN CONTINUOUS CREATE CONTINUOUS QUERY ops.tool_count
WITH (event_time = 'event_time', watermark_delay = '30 seconds',
      allowed_lateness = '2 minutes', state_ttl = '1 hour')
AS SELECT project_id, TUMBLE_START(event_time, INTERVAL '5' MINUTE) AS window_start,
          COUNT(*) AS calls
FROM trajectory.validation_input
WHERE event_kind = 'tool_result'
GROUP BY project_id, TUMBLE_START(event_time, INTERVAL '5' MINUTE);
```

`trajectory.runs` exposes scoped run and trace IDs, UTC start time, status and authorized content projections. The newest-first run search uses the versioned, fully scoped logical key in Part IV §3 to resolve ties, including runs with identical external IDs in different projects. The example window query keys replacements by project and window start. Views run under the caller’s current effective policy and cannot widen permissions inherited from source fields or derived values. For a dataset job, bind the release and explicit projected columns through the same grammar. Expired or unauthorized releases, unsupported operators and exceeded resource limits use distinct errors. Exact results that stop at a resource limit return an error or a resumable job with status. A truncated prefix cannot be reported as a completed exact query.

**Reference CORE batch join.** Require a single-worker three-table equijoin on tenant, project and an explicit subject key, with an inner/left equijoin at each stage. A worker may open multiple pinned shard files. The coordinator can run disjoint worker-local joins only if it proves all rows for each key are colocated and outer-join unmatched rows are emitted once. The reference acceptance cell admits up to 4 GiB of projected uncompressed Arrow input across the three relations, including up to 512 MiB combined build inputs, up to 4 GiB of output, a 1 GiB execution-memory grant and 8 GiB of spill per worker. Freeze row widths, multiplicities, null keys and hot-key skew with the fixture. These are proposed qualification limits. A release publishes the passing envelope and advertised concurrency. Estimates select a plan. Runtime guards enforce actual limits and return `RESOURCE_LIMIT` if exceeded. An installation below the reference envelope must disclose its narrower scope.

**Distributed analytics gate.** Independently place events, feedback and feature rows for the same subjects on different shards. Include many-to-many keys, duplicates, nulls, missing feedback and a skewed tenant. Compare the ordered result where ORDER BY is total, otherwise the row multiset, with a deterministic batch oracle at the same release. Run the local-sized corpus in CORE. Increase the dataset beyond the single-worker envelope and distribute by incompatible keys to force a shuffle in DISTRIBUTED_JOIN. Kill an executor after shuffle output, retry a stage, cancel a second job and verify result equality, bounded spill, effect on the other tenant and released grants. CORE returns a capability or resource error when it cannot serve the larger plan. A full general-distributed-analytics claim requires this test on the advertised production topology.

The join fixture exposes public views of events, one row per feedback item and one row per feature revision in the pinned fixture. The scoped subject and feature revision are part of the test contract. Multiple feedback rows intentionally produce multiple output rows. The left join retains an event without feedback.

```sql
AT RELEASE 'R42'
SELECT e.event_key, f.feedback_id, x.feature_value
FROM trajectory.events AS e
LEFT JOIN trajectory.feedback_items AS f
  ON e.tenant_id = f.tenant_id AND e.project_id = f.project_id
 AND e.event_key = f.subject_key
JOIN trajectory.event_features AS x
  ON e.tenant_id = x.tenant_id AND e.project_id = x.project_id
 AND e.event_key = x.subject_key
WHERE e.project_id = $1 AND x.feature_revision = $2;
```

##### Distributed join diagnostics

`EXPLAIN` and the governed job record identify the bound cut, projected input/output, build grant, memory/spill limits, partitioning proof or exchange, stage attempt and assigned partition IDs. An executor validates the signed assignment and current policy on retry. Execution charges and bounds use actual bytes. The local and distributed test cells retain the same join semantics, multiplicity and null behavior. Advertise capacity and supported concurrency only for the measured configuration.

**Acceptance · Query and runtime, G3/G5.** Exercise nulls, unmatched left rows, duplicates, a hot tenant, actual limit overruns and cancellation. Force a cross-shard shuffle, lose an executor and retry. Compare the full multiset or totally ordered output to an independent batch result, check grants are released and measure spill. Advertise the envelope actually passed.


### 8. Evolution, privacy and recovery

**Migration.** Persist `proposed → validated → approved → prepared → dual_run/backfill → verified → active → deprecated → retired`, with failed/cancelled/rolled-back outcomes. Dependency analysis covers source mappings, tables, query plans, operator state, output ownership, repair dependencies, indexes, replicas, datasets and readers. Owner signs compatibility by surface. Preserve field IDs and units; a meaning change introduces a new identity. Decode with the writer schema even for late data. Validate widenings and nullability in both read directions. Compare shadow output with old output on equal cuts; use row counts, checksums, null/error rates, late cases and trace fixtures. Activate the alias with a single fenced release operation that carries output-owner generations and repair epochs; unresolved repair-owned keys remain authoritative. Invalidate prepared plans and tickets whose schema is incompatible. Roll back to a compatible generation caught up through the cutover frontier; otherwise replay from a shared checkpoint before routing back. Never restore incompatible operator state into a changed query or bypass a repair fence during rollback. Retired schemas remain readable while authorized retained data depends on them.

**Deletion.** Resolve subject → affected objects/keys from a governed reverse inventory. Record the erasure request and hold decision durably. Increment a policy epoch and suppress reads immediately; check epoch when issuing and consuming tickets, on paginated/resumed reads and before each export publication. Invalidate caches and interrupt active jobs that might emit restricted content. Quarantine an entire affected export or aggregate until it is safely re-derived if individual subtraction is impossible; affected repair-owned outputs remain fenced until re-derived. Hold-only copies remain in restricted custody. Copy-on-write rewrite shared containers that still cover other subjects, or cryptographically erase an independently keyed object when the custody model proves no recoverable alternate key. Purge old object generations, identity/dedupe artifacts, repair and dirty-key state, indexes, staging, replicas, checkpoints and managed exports under the retention/hold policy. Post-erasure retries follow EVT-05; exact-dedupe promises never override erasure. Register backup expiry or targeted key destruction and reapply the independent current suppression ledger **before** restored data becomes accessible. Report managed completion separately from issued downloads, and record notification/contract status for externally held copies. A signed URL cannot be recalled after plaintext has left custody; use authorized streaming access where immediate revocation is required. Test lagging region, stale replica and repair-replay fail-closed behavior. [S3 presigned URL semantics](https://docs.aws.amazon.com/AmazonS3/latest/userguide/using-presigned-url.html)

**GC race.** GC first marks a candidate retired, then rechecks active release roots, pins, in-flight intents, holds, restore floors and live leases after a grace period. Publishing, acquiring a new pin and marking retirement use mutually exclusive catalog preconditions. A committed pin protects only data that remains authorized. On object deletion errors retry by generation and ledger ID. Abort on ambiguous reachability and alert on retained debt. Separate plaintext access from physical cleanup progress so a stalled erase task cannot re-enable reads.

**Recovery.** In-region HA protects acknowledged journal pointers and their required payload objects against the stated node failure. Region DR requires copies of catalog WAL/backups, immutable releases and all dependency objects plus keys, current policy, revocation and output-arbitration/repair state. Failover only to the latest verified closed dependency cut. Fence the old region for writes, restore schema/policy first, verify missing objects, restore repair ownership and reconcile acknowledgements against the declared RPO before enabling clients. Test archive-to-normalizer and archive-to-stream backfill after ingress retention expiry. Qualify restoration of a catalog populated to its projected retention horizon, including sealed receipt directories, identity indexes and repair overlays, not just empty cluster startup.

**Platform upgrades.** Maintain a compatibility matrix for gateway/worker/RPC versions, catalog schema migrations, Lance table/file feature flags, UDF bundles, DataFusion/Ballista plans and streaming checkpoints. Rolling deployment MUST preserve fenced publication and arbitration with every supported mixed-version pair. Expand/contract catalog migrations use backward-compatible intermediate versions and idempotent rollback or roll-forward. An upgrade pauses only affected dependency domains, not global ingestion. Old query/export jobs complete, cancel safely or migrate explicitly. Arroyo checkpoint or bounded-state incompatibility launches a new generation at a recorded cut and runs parity before cutover; incompatible state is never forced into a new binary. Test rollback with active repairs, schema migration, prepared tickets and in-flight exports.

#### 8.1 Policy decisions and tenant scan accounting

**Authorization.** The identity service authenticates the principal. The catalog stores tenant-scoped role grants and versioned role permissions for actions such as read, define a view, export, share and administer. The policy service supplies trusted attributes, including project membership, data classification clearance, permitted purpose and hold-only custody. Validate issuer and audience for identity claims. Resource labels come from the current governed catalog. A query parameter or client-declared purpose can narrow an authorized purpose only.

Evaluate each action with the current policy epoch. Require an applicable role grant and a satisfied attribute predicate for the tenant, resource, row, field/path and purpose. Explicit deny overrides allow. Absent membership or a missing required attribute denies access. Audit the decision ID, policy revision, principal, affected resource scope and action without recording restricted payloads. Signed executor grants bind the resulting projection, predicate and epoch. On role or classification change invalidate affected tickets, caches and grants, check again before page delivery or export publication and suppress stale results. G3/G4 revokes a project role between two pages and during an export. Verify that the revoked principal cannot fetch page two or publish the export and that another permitted principal can finish.

**Scan allowance.** Each tenant has an epoch-scoped byte allowance per window and optional per-job cap. Define a chargeable read as an issued encoded input byte range in data, index, manifest or authorized external payload storage, including equivalent cache ranges. A predicate matching one row can charge many ranges. Count cache-hit bytes toward the scan allowance, classify their storage I/O separately, and exclude output bytes, decompression expansion and spill from this meter. Those resources retain their own budgets. An exact fallback scan, a speculative attempt and a physical reread after failure all consume allowance.

The coordinator atomically reserves bounded byte grants against the tenant/window and job before dispatch. Workers debit a range against a grant before handing it to the cache or storage client. Record a unique range-operation ID and logical job/stage/attempt ID. Replayed accounting messages settle once. A genuine new I/O attempt gets a new operation ID. Workers cannot exceed their grant, share unused grants, or issue new work under a revoked epoch. Fence old workers and settle known debits before returning unused credit. On an uncertain debit or lost worker retain the uncertain ceiling until reconciliation or window expiry and show it separately. Across workers, settled charges plus outstanding reservations cannot exceed the admitted budget.

**Client outcome.** If the next range would exceed either cap, stop, return `SCAN_QUOTA_EXCEEDED` and persist the latest safe resume position if supported. When a client has already received batches, the terminal status and incomplete flag identify the unfinished job. A resumed job acquires fresh allowance and revalidates the pinned inputs and current policy. G3 runs a sparse-result scan with two workers, an index-coverage fallback, a lost accounting reply, a retried read and a concurrent second tenant. Compare debits to the issued-range log, assert the first tenant stays within quota and the other tenant retains its own allowance.

##### Ledger placement and the control-plane write budget

v0.11 required a unique operation ID and a debit for every issued byte range, and a catalog registration for every journal batch, without stating where those records live or how many synchronous catalog writes they imply. A synchronous HA catalog write per issued range would exceed every other control-plane load by orders of magnitude.

- **Quota ledger.** The coordinator records only **grant leases** in the HA catalog: tenant, window, job/stage/attempt, epoch, byte ceiling and expiry. A grant is a bounded chunk; 64–256 MiB is a candidate range to calibrate. Workers debit ranges against the lease in a worker-local append-only journal keyed by range-operation ID and settle in batches at grant exhaustion, at a short settlement interval and at stage end. Settlement is idempotent by operation ID. The uncertain ceiling for a lost worker is its unsettled lease remainder, which bounds over-admission to one grant per worker. The issued-range log used by the G3 reconciliation is written to object storage, not to the catalog.
- **Write budget.** P0 freezes, and G5 measures at the retention-scale population, a budget of synchronous catalog commits per second for each class below. Only the receipt row follows from figures already in this document; the others are to be measured.

| Commit class | Driver | Planning figure |
|---|---|---|
| Receipt registration | Non-empty journal batches | Up to 256/s at 64 partitions and the fixed 250 ms comparison timer (§5); lower with adaptive packing |
| Release publication | Active domains × seal cadence | Set with the freshness tier (Part I §5) |
| Arbitration, repair and invalidation outbox | Corrections and late events per second; touched arbitration pages | Measure at G2 under the repair-storm fixture |
| Pins, tickets and cursors | Interactive query starts; long-lived exports | Lease or batch wherever a per-request commit is avoidable |
| Scan-grant leases and settlements | Concurrent scan stages ÷ grant size | Bounded by the leased-grant rule above |
| Maintenance units and deletion permits | Compaction and index units completed | Measure at G3/G5 |

The sum, with headroom for failover catch-up, MUST stay inside the measured serializable commit capacity of the selected HA catalog at its P99 latency target. A class that would exceed its budget is redesigned to lease, batch or shard by domain before the capacity gate. Tolerating a higher serialization-abort rate or weakening durability is not an admissible fix.

**Acceptance · Storage and SRE, G0/G5.** Publish the frozen budget with the P0 measurement contracts. At G5 record commits per second, abort and retry rates and P99 commit latency per class during the 24-hour mixed run and during a catalog failover. Verify that a scan with thousands of issued ranges produces only lease and settlement commits and that the settled total equals the issued-range log.

##### Authorization on delivery and range accounting

Use the same governed query and export paths for Flight, HTTP, MCP and WebSockets. Revalidate authorization before delivering the next page, message, group count, snippet or export handle and at export publication. Derive preview, group and cache visibility from the effective field policy. Scope caches and tokens by principal or proven equivalent policy domain, purpose and policy epoch. Charge every issued byte range, including bytes between coalesced postings and bytes read by exact residual scans. The existing range-operation ID distinguishes a repeated accounting message from a physical reread. Honor revocation and incomplete-result reporting through reconnect and retry.

**Acceptance · Security and query, G3/G4.** Revoke a field while a stream, paginated cluster query and export are in flight. Verify subsequent delivery respects the new policy. Lose a debit reply, inject a short read and exhaust a grant on residual scanning. Reconcile issued bytes and terminal partial-result status against the ledger.


### 9. Rust workspace and ownership

The following are proposed workspace crates/binaries. They are implementation contracts, not APIs claimed to exist upstream.

| Crate or binary | Responsibilities | Main dependencies/boundary |
|---|---|---|
| `trajectory-model`, `trajectory-adapters` | Versioned protobuf/Arrow schema, domain keys, identity/reducer rules, capture fidelity; native/OTLP/OpenInference/ATIF mapping | `prost`, `opentelemetry-proto`, Arrow arrays, streaming JSON parser with duplicate-key detection; no network in reducers |
| `trajectory-ingest`, `trajectory-journal` | Authenticated receiver, bounded admission, streaming upload, hashing, batch receipts, partition tail, retry/retention | Tokio, `tonic`, HTTP, `object_store`, catalog interface |
| `trajectory-catalog` | Fencing, intents, exact source cuts, segment roots, pins, migrations, schema registry, outbox, erasure ledger, identity lifecycle and output arbitration | Initial PostgreSQL via `sqlx`, or optional object-CAS profile in §11; transaction-domain APIs are shared |
| `trajectory-writer`, `trajectory-reconcile` | Exact dedupe, raw/normalized writes, replay layout, dirty-key/dependency processing, repair overlays, verified handback, Lance maintenance requests and checkpoints | Lance, `arrow-array`, DataFusion, bounded merge/spill and background pool |
| `trajectory-stream` | Shared semantic bundles, source splits, bounded committed execution, optional Arroyo checkpoint metadata and stage/complete/restore sink, arbitration preconditions and subscription changelog | Initial bounded worker; optional Arroyo integration across versioned interfaces |
| `trajectory-query`, `trajectory-trace` | Flight SQL, logical views, scalar/JSON kernels, exact-policy fallback, distributed scan codec, pagination, graph traversal and latest-N | DataFusion, `arrow-flight`, Lance provider, optional Ballista |
| `trajectory-query` and `trajectory-trace` observability modules | Typed scoped AST, member/witness resolution, search certificates, thread projections, dashboard queries, saved views and findings | Parts III–IV; flight and HTTP expose the same cut |
| Monitoring workers in `trajectory-stream` | Alert state and outbox, evaluator run identity, feedback actions and scoped investigation links | Parts III and V; retries and corrections are explicit |
| `trajectory-export`, `trajectory-admin` | Dataset eligibility, dataset delivery, migration/DR/erasure jobs, admission and lineage | ATIF adapter, Arrow IPC, Parquet default and optional Vortex writer, catalog and policy interfaces (Part II §7.1) |
| `trajectory-conformance` | Versioned wire and Arrow fixtures, independent expected rows, cross-process resume and upgrade tests | P0/G0 first deliverable with Cargo.lock. Exercises real provider and journal boundaries at G1. |
| Optional MCP transport in the query gateway | Scoped tool discovery, protocol negotiation, cancellation and dispatch to native APIs | Query and export owners share policy, quota, cut and idempotency contracts. |

Illustrative Rust boundary types follow. A public receipt frontier carries the **next batch exclusive** per partition incarnation. For a resolved prefix through batch 101, encode 102. Part IV §1 defines the v2 wire form, typed dependencies and legacy handling. The catalog operation carries every assertion needed for a single logical publication; acking a source cursor is never an independent source of truth.

```rust
struct Position {
    incarnation: SourceId,
    partition: PartitionId,
    next_batch_exclusive: u64,
}

struct PublishRequest {
    commit_id: CommitId,
    domain: DomainId,
    generation: FenceToken,
    predecessor: ReleaseId,
    input_bounds: Vec<SourceInterval>, // inclusive low, exclusive high
    staged_manifest: CheckedObject,
    schema_epoch: u64,
    policy_epoch: u64,
}

enum PublishOutcome {
    Published(ReleaseId),
    PreviouslyPublished(ReleaseId),
    StalePrecondition,
}

trait ReleaseCatalog {
    async fn publish(&self, request: PublishRequest) -> Result<PublishOutcome, Error>;
    async fn resolve_commit(&self, id: CommitId) -> Result<Option<ReleaseId>, Error>;
}
```

Use batch-aligned cuts in the first release; within-batch ordinals remain addressable for trace evidence. Multi-source jobs must carry every split, including explicit idle assignments. The release domain determines which metadata can change atomically. For continuous outputs, `staged_manifest` also names the proposed arbitration root, touched ownership shards and the complete publication-write-set digest; the publish transaction verifies domain closure and the expected owner/epoch/revision/predecessor preconditions without inlining every output key into the API request. `PublishRequest.domain` MUST identify the single serializable release domain containing every write in that atomic generation. A cross-domain write set fails validation before processing rather than being split across independent publish calls. `Error` distinguishes retryable transport errors, ambiguous outcome and permanent validation errors; only ambiguous/retryable operations with stable tokens are retried. Store scoped commit identity and validate the original logical intent on `PreviouslyPublished`. Treat digest mismatch for the winning contents as corruption. Wire schemas version independently from Rust enum layouts.

##### Rust and Arrow conformance package

P0 delivers `trajectory-conformance` with a pinned Cargo workspace, `Cargo.lock`, versioned wire fixtures, schema fingerprints and compatibility tests. The public identity types distinguish typed native IDs from fixed-width OTLP IDs. External IDs round-trip with their source namespace, original type and original bytes. Keep `start_time` nullable for end-only events. A resolved position includes partition, incarnation, batch sequence and ordinal where selection is per event. A minimum cut is a vector. The Rust visibility result distinguishes `Included`, `Excluded` and `ProofUnavailable`. Unknown proof routes to equivalent sealed evidence or a typed failure.

| Arrow relation | Minimum physical-to-public mapping |
|---|---|
| `raw_receipts` | Scoped token/digest, request and per-ordinal dispositions, full receipt position, immutable bytes or protected evidence reference, linked media versions and mapping/capture version. A batch-level manifest may supply shared fields through an immutable ID. |
| `runs` | Scoped typed run/trace/parent identities, revision, source cut, nullable start/end, state, strict versioned JSON metadata, permitted optional previews with truncation status, and full payload references. OTLP fixed-width projections preserve their separate public meaning. |
| `trace_edges` | Typed endpoints, edge kind, revision and full partition/incarnation/batch/ordinal evidence or a lossless immutable mapping. Preserve cross-trace policy and dangling edges. |
| `window_deltas` | Query ID/generation, group and window, source revision/change ID, operation and signed contribution or replacement generation, input vector, predecessor generation, currency/scale where applicable, and owner/repair epoch. |

Rust interfaces cover fenced journal append/decision lookup, cut pin/reopen/eligibility, exact identity lookup and conditional insert, revision-aware cache reads, index candidate coverage and fallback, and aggregate publication. MCP handlers must exercise the same typed query/export operations as the native client. CI reads retained old Arrow batches using stable registry field IDs, JSON extension name and codec version. Round-trip the full descriptor in IV §1 with both shards present and unequal frontiers, then round-trip a two-domain `ReceiptCutSet/v1` with unequal domain frontiers and distinct policy fingerprints. Check every required proof reference and resume from a separate process. Attach build and conformance results to the release manifest before declaring support.

**Acceptance · Rust platform and QA, G0/G1.** Build the locked workspace in CI. Round-trip the published two-shard cut JSON and two-domain cut-set JSON losslessly. Reopen old Arrow data, an arbitrary native trace ID, an end-only span and an externally stored raw payload. Replay duplicate multi-partition changes, partial acceptance and mixed-currency data. A second process must reproduce the same rows, receipts and declared error outcomes.


### 10. Capacity, acceptance and build order

At the proposed sustained rate the system admits 8.64 billion metadata events/day. An exact dedupe directory costing even **32 bytes per distinct event** would add about **276 GB/day** before realistic scoped keys, revisions, replicas, file indexes and write amplification; 32 bytes is an illustrative lower-bound sensitivity, not a capacity estimate. Benchmark lookup *and* rebuild throughput; a SQL unique index over every event in the control database is a poor baseline. At 256 non-empty journal batch commits/s, a day yields about **22.1 million batch entries**; compact sealed range-directory leaves, rotate source partitions by lifecycle, prune or archive resolved tokens according to the advertised retry horizon and measure restore time. Add release roots, identity lifecycle, repair dependencies, arbitration epochs and pins to the metadata census. Journal capacity for a 24-hour raw outage at 2,000 bytes/event is at least **17.28 TB of metadata** before separate blob bytes, redundancy and headroom. Stopping new traffic alone does not protect old receipts from time-based deletion.

Use separate ledgers for logical canonical bytes, primary compressed data, raw fidelity bytes not shared with journal storage, unique blob generations, indexes, version-pinned historical segments, stream state, replicas, staging and compaction headroom. Count shared physical objects once per actual copy. Model regional replication and erasure coding according to billed physical storage; do not multiply a managed service's already-inclusive price twice. Publish ingest/repair CPU, peak spill, object GET/PUT/LIST, egress and storage cost per million admitted logical events, replay page, scanned TB and exported TB. For an outage with backlog `B`, live intake `r` and post-recovery processing `c`, catch-up time is at least `B / (c − r)` when `c > r`. Measure the service rate with live tenants still active.

| Gate | Implement and run | Pass / release decision |
|---|---|---|
| G0 · component fit and profile selection | **P0 mandatory baseline:** freeze artifacts and corpus; compile the Lance/DataFusion provider and Flight SQL on the same pins; deliver the locked Rust/Arrow conformance package, two-shard and multi-domain wire fixtures, public SQL/profile/measurement definitions, reference join limits, maintenance-unit budgets, search fixture, expansion ledger, quota units, golden descriptor digests (Part IV §1) and the control-plane write budget (§8.1). **P0S selection:** select one initial journal/catalog topology; compare OpenObserve/GreptimeDB for trace queries, OSS Lance MemWAL vs object+catalog for receipts (S2 optional) and Lance vs Iceberg/Parquet for representative scans. For the optional Vortex profile, check writer/reader compatibility and reopen a fixture under Part II §7.1. Test Ballista partition slicing only if selected. The Arroyo source/sink/checkpoint and controller-loss experiment belongs to its deferred profile. | P0 passes only with lockfiles, license review, a green conformance baseline and frozen measurement contracts. P0S stores fixture results, tail latencies, missing capabilities and the CORE selection. Publish the enabled profile matrix at P0S exit. Arroyo, Ballista and Rust-only control-plane work are not CORE prerequisites; a missing required hook selects the bounded fallback. P1 cannot start before the CORE journal and sealed-read topology are selected. |
| G1 · minimal vertical slice | One project, two virtual partitions, HA PostgreSQL metadata and sealed Lance releases. Submit native and OTLP events plus external blob; kill a receiver between object write/transaction/reply; resume raw writer; query through Flight SQL and trace pagination. **The stream-processing lead owns and implements one bounded committed aggregation** on the native Rust worker, using the storage lead's release/arbitration interfaces, without Ballista, DWS or an Arroyo dependency. | All acknowledged receipt coordinates and bytes recover; normalized expected unique keys, conflicts and dispositions agree with an independent fixture. No reader sees a partial release. The stream-processing lead signs off bounded-output restart from durable state without duplicate publication and exact parity with the independent same-cut aggregate oracle. Test producer/adapter provenance separately and verify the v2 abort-hole and incarnation cases under Part IV §1. |
| G2 · stream and arbitration correctness | Five-minute error metric, two-source bounded tool/result join, restart at each durable transition, duplicate publish and seven-day-late correction. Force reordering, skew, idleness, repair-versus-fast races, new events while repair-owned, transitive downstream invalidation, the cross-domain invalidation outbox (§6) and verified handback. P2S owns this gate for CORE. When trialing FAST_ARROYO, run it in shadow mode and pass its own checkpoint/controller matrix before enablement. | Exact authoritative results equal the snapshot batch oracle at the same cut. Zero stale-fast overwrites or omitted post-repair events. Show preliminary freshness, close lag, repair lag and `reconciled_cut` separately. State respects its cap; timed-out repair ownership never reverts silently. Run the Part II §6.1 user SQL validation fixture and compare both output views after a late revision. |
| G3 · query, migration and upgrades | Cold/warm indexed search, giant-trace pages, nested/ambiguous JSON, versioned projections, shadow indexes, mixed schema/software versions, simultaneous compaction/backfill and rolling rollback with active repairs. For `DISTRIBUTED_JOIN`, force custom-stage partition slicing, uneven/empty partitions and shuffle loss. | Query plans/bytes satisfy budgets; pages match snapshot order; denied rows stay excluded; failures cause consistent retry or declared failure. Pass JSON-01–20 and SCH-01–73 fixtures. Distributed rows/aggregates equal single-node DataFusion before that capability is advertised. Require public SQL cells, the scalar CORE search oracle and restartable maintenance. Test cache/scan charging and the qualified join envelopes. |
| G4 · learning and governance | Round-trip selected ATIF versions, train/test leakage checks, deterministic SFT/RL rows, late labels, hold/delete including identity history, repair-state suppression, cache invalidation, export revocation and populated region restore. | Match expected row/logical checksums for retained authorized data; zero unauthorized matches after suppression. Post-erasure retries follow EVT-05. Produce purge/hold/external-copy and restored-arbitration reconciliation reports. Change role membership mid-page and during export. Reconcile the resumed export with current policy, job metrics and billing attribution. |
| G5 · production evidence | Use 1 TB and 100 TB calibration tiers, then **physically load 1 PB of representative logical canonical data**. Verify the signed operating-state manifest from Part I §5 against organic calibration before starting the mixed 24-hour workload. Vary partitions, skew and failure domains. Test cold caches, brokerless outage, projected retention-scale catalog/token/identity populations, populated-catalog failover/restore, repair storms, long-lived pins and sustained compaction. | 1 PB production qualification requires measured results. Report metadata and identity rebuild slopes as well as data scans. A 5 PB expansion model must show observed slopes/saturation, manifest populations, object IOPS, uncertainty and headroom; run a 5 PB physical trial to claim measured 5 PB readiness. Repeat the maintenance fault test, tenant accounting and compatibility under shard expansion. Include measured continuity and recovery in the 5 PB expansion dossier. |

Record offered/admitted/committed rates and rejected counts, P50/P95/P99, timeouts, oldest unseen receipt, blob traffic, failure injection timestamps and resource caps. Reconcile counts from a producer-side ground-truth manifest; use an independent batch oracle with golden results rather than trusting the two code paths to have different bugs. Include a hot tenant with large blobs and long traces while another tenant serves small queries. Separate cold-cache from warm-cache runs, record object-store throttling and loss domains, and report measured service availability over its contractual interval. Conditional DWS admission retains the original P95 ≤10 s canonical-to-replica freshness proposal and its workload/economic gates.

#### 10.1 Runtime metrics and cost attribution

| Operational record | Unit, scope and acceptance |
|---|---|
| Checkpoint | Emit duration in seconds from barrier initiation to durable publication, with a separate observed duration for failures and cancellations. Export age of last success and configured interval separately. Attribute to query generation and workload class. |
| Export | Publish rows/s and uncompressed logical bytes/s during export plus committed rows, encoded output bytes, attempts, elapsed time, retries and terminal outcome. For a resumed job, logical completed rows count once. An idle interval has zero throughput while the job remains active. |
| Scan job | Expose `job_id`, state, completed/total splits (unknown total permitted), `bytes_scanned`, cache-hit/miss requests and bytes, storage bytes read, spill, quota bytes charged/reserved/uncertain, start/end and cancellation/failure reason via the governed jobs view and job status API. `bytes_scanned` counts encoded range bytes actually delivered to readers across attempts, including cache hits. Quota charges count issued ranges, so failed or short reads can explain a positive difference. Preserve the last counters on cancellation. |
| Tenant usage and cost | Attribute scan, index build, compaction, checkpoint, export and repair CPU-seconds, storage byte-hours, requests, network, and spill to a tenant and workload. For shared work allocate by measured input bytes for that job or byte-hours for shared storage. Record rule/version, price period/currency and unallocated overhead. Reconcile allocations plus unallocated cost to the billing-period total. |

Keep tenant/job IDs in governed usage records and return them through authorized queries. Publish bounded-cardinality metric labels for system dashboards. G3/G5 joins a cancelled scan and a resumed export to the usage ledger by job ID. Inject a short read, duplicate usage delivery and checkpoint failure. Assert cache and storage totals match the read log, unique export counts match its manifest and allocated charges reconcile to the source bill or priced deployment ledger.

##### Latency clocks and read amplification

Correlate stages by scoped logical request, accepted receipt and query/cut ID. Measure client send to ACK at the client, queue admission to durable decision at the writer, and client send to first preliminary delivery at an observing client. Measure ACK to first independent committed read and ACK to first indexed match with an external probe, recording its interval. For signed time differences across processes record synchronization uncertainty or use one observing clock. Distinguish operator lag from end-to-end latency. Also report oldest queued age, durable replication lag, uncertain quota debits, encoded preview response bytes, actual bytes read per useful posting byte and cold object requests. Preserve the metadata-only benchmark separately from preview and full-payload workloads.

**Acceptance · SRE and query, G3/G5.** Trace the same receipt ID through each clock. Run a short read, a lost reply, a cancelled scan and a resumed export. Reconcile job counters against issued ranges, read logs and the cost ledger. Publish latency distributions for equivalent payload projections.


#### 10.2 Compatibility during expansion to 5 PB

Before moving shards, freeze a workload ledger containing public table and field IDs, schema and SQL dialect versions, a still-valid page cursor, a named release, an open producer receipt, a retained training dataset and expected ordered row hashes. Pin the artifacts for the drill. Keep authorization unchanged for the continuity test and run a separate revocation case. Choose the cursor lifetime and run duration so the resumed page is within its original validity.

Add storage/query capacity, split a hot shard across partition incarnations, fence the old writer and publish the epoch mapping under Part II §4. Keep the old versions reachable. Recover a worker during movement while a smaller tenant continues queries. From a second process resume the cursor, resolve the receipt, repeat the old-release SQL and reproduce the authorized training dataset with the same logical row hashes. Check absence of lost/duplicate keys, stale grants or cross-tenant reads. Compare tenant tails, recovery and catch-up with the existing profile budgets. A moved object address cannot change a catalog identity or the public meaning of a retained dataset version.

Each deployment manifest names journal and historical storage classes, region/failure domains, retrieval delays, throughput/request limits, restore procedure and which pinned-read SLOs each class can serve. The initial S3 Standard profile uses that class for the timed run. An archival class requiring restore must advertise that delay and meet the claimed read and recovery contract before receiving still-pinned inputs.

Run the compatibility drill on the organic calibration topology and on the G5 expansion rehearsal at the physically loaded 1 PB deployment. Attach measured before/after results, skew, class transitions and recovery to the 5 PB model, with assumptions, capacity ceilings and uncertainty. A calibrated model supports an expansion plan. Only a physical 5 PB run supports a measured 5 PB operating claim.

##### Live cuts during shard expansion

Include a portable two-shard live cut and its immutable partition-incarnation map when that capability is advertised. Retain the original generations or a verified equivalent materialization for the lifetime of the pin. Measure continuity under unchanged authorization, then separately revoke access while moving a shard. Record timed storage classes and restore delays alongside the measured 1 PB ledger and assumptions in the 5 PB expansion model.

**Acceptance · Platform and SRE, G5.** Split a hot shard, fence its old writer, recover a worker and let a smaller tenant continue querying. From a second process verify ordered page hashes, the receipt outcome, the dataset digest and the live cut within their declared lifetimes. Report the physical footprint tested, retrieval delays and assumptions behind extrapolation.


### 11. Optional deployment with only Rust framework service processes

Use the `RUST_ONLY` profile if the operator also excludes PostgreSQL and the standard Arroyo distributed control plane. It implements the same journal, catalog, arbitration and query-facing semantics. The object store remains an external storage API; if its implementation language also matters, qualify the selected deployment against the same durability, read-after-write and conditional-write tests. This profile requires additional Rust work and is not an initial CORE dependency. The bounded worker below is shared with CORE, but the object-CAS catalog is independently qualified.

**Catalog.** Implement each transactional domain as immutable sorted metadata pages and a small `HEAD` object, updated with the `object_store` crate's conditional create/update against the exact observed object version. The root references source heads and receipt-token indexes, release heads, fencing epoch, intents/pins, output-arbitration and repair roots, revocations and outbox positions through copy-on-write pages. Prepare data and the new pages, then commit with one compare-and-swap. On timeout, resolve the operation token through the current root or its retained operation index; never assume failure from a timeout. Store monotonic generation and a unique root nonce to prevent stale reuse. A losing writer reloads and revalidates. Correctness relies on linearizable per-key conditional operations on the **actual storage backend**. An unsupported or emulated unconditional overwrite fails the deployment gate. Benchmark contention and tail latency as commit frequency and arbitration-shard population rise. [Rust `PutMode`](https://docs.rs/object_store/latest/object_store/enum.PutMode.html)

Co-locate the keys participating in a transaction in one domain. Split overloaded domains at a sealed cut; keep each journal partition, token scope and owner together. For cross-domain named cuts, pin the immutable component roots, check all dependencies and current policy, then conditionally publish the descriptor in a separate release domain. Failed partial preparations expose no descriptor and expire via leases. For cross-domain policy changes, use a monotonic tenant policy authority read before serving; fail closed if its freshness cannot be established. Use an explicit barrier for clients requesting an aligned cut. Do not infer a globally serializable instant from several independent object reads.

**Bounded Rust streaming worker.** Use `sqlparser`/DataFusion validation and Arrow physical expressions for a published allowlist. Lower filter/project, tumbling/hopping windows and finite time-bound equijoins into keyed operators. Partition on grouping/join keys, hash-shuffle sealed Arrow batches with source ranges for multi-partition operators, apply insert/retract to a keyed accumulator, and keep per-side join buffers plus timers to the declared watermark horizon. Implement invertible `COUNT`/exact decimal `SUM` and keyed output replacement first. For non-invertible aggregates use bounded recomputation from retained contributions or reject the plan. Evict state only after both join bounds and the lateness policy permit it. Enforce memory and disk quotas with partitioned spill and backpressure. Implement the §6 output-owner and repair-epoch checks in the publication path. This worker supplies the initial CORE committed SQL subset and the optional Rust-only profile; gate every public operation before advertising it.

Use an embedded Rust ordered store such as `redb` per worker for local state, copy or checkpoint consistent pages/blobs to durable object storage, and record their digests. A local database transaction alone does not survive loss of the node. Align barriers at all shuffle inputs, seal each split's state, timers, idleness decisions, partition map and output deltas. Publish one checkpoint manifest with the input vector, operator-state roots and output roots using the catalog protocol. On restart restore those roots and replay subsequent journal-derived facts. On rescale stop at an aligned checkpoint, reassign virtual key groups and resume after fencing old owners. Maintain the independent batch repair loop in §6. Validate late, duplicate and correction fixtures against the independent batch reference. Test parity with Arroyo if that profile is commissioned. Benchmark checkpoint bandwidth, spill and skew. [Rust `redb`](https://docs.rs/redb/latest/redb/)

**Implementation order.** Ship CORE G1 with PostgreSQL metadata and a single-worker bounded aggregation, then complete multi-input barriers, distributed shuffle, bounded join, arbitration and recovery before CORE G2/G5 qualification. Develop `RUST_ONLY` as a separable workstream: first pass the same G1 fixtures with the object-CAS catalog, then pass G2 arbitration/crash tests and populated-catalog recovery before advertising it. Retain DataFusion, Arrow, Lance, Flight SQL and the same Rust application code for querying, tracing, exports and governance. Neither a new consensus algorithm nor a general-purpose SQL database is required.

### 12. Decisions that require deployment data

| Decision owner | Evidence needed before production sign-off |
|---|---|
| Storage/platform | Failure-domain and hold requirements; object backend conditional-write and durability behavior; payload sizes, retention, identity horizon, token TTL, journal cost, release-root/arbitration populations and populated-catalog restore envelope. Choose one initial journal backend from G0. |
| Streaming/data | Representative query allowlist, dependence on preliminary versus reconciled SQL results, tolerated lateness and repair deadline, dirty-key/repair-storm budgets and handback policy. Measure Arroyo hooks, controller failures and state upgrades before enabling `FAST_ARROYO`; otherwise use bounded-worker equivalence. |
| Query/infra | Tenant skew, cold/warm concurrent traces and scans, index/validity coverage, compatible Lance/DataFusion/Ballista pins, custom-node partition slicing, shuffle recovery, mixed-version upgrades and predeclared cost limits. |
| Governance/ML | Capture permission per data class, erase/hold jurisdictions and deadlines, post-erasure retry policy and any permitted suppression-token custody, ATIF profiles, release revocation, external-export custody, action-mask conventions and dataset split groups. |
| Production owner | Signed benchmark recipe, enabled capability profiles, 1 PB measured evidence including metadata populations, reviewed 5 PB scaling model or run, monthly availability data, rolling-upgrade evidence and tested disaster recovery. Until these exist the system is a buildable reference design. |

## Part III — Competitive requirements and query coverage

The standalone [Agent Trajectory Competitor Comparison v0.12](./Agent_Trajectory_Competitor_Comparison_v0.12.md) compares this architecture with LangSmith/SmithDB, Braintrust/Brainstore/Tantivy, Langfuse, Phoenix OSS, Arize AX, Amazon Bedrock AgentCore, AgentLogsBench, TRAIL and Harbor ATIF, and screens OpenObserve, GreptimeDB and Pydantic Logfire as adjacent object-storage engines. This part retains the testable LangSmith/SmithDB query inventory and product release contracts; the separate document supplies the wider build-versus-integrate analysis and dated primary evidence.

### 1. Release decision and validation of v0.5

v0.5 provides a strong storage contract for accepted evidence, versioned snapshots and late correction. A team could implement every mandatory v0.5 requirement and still ship a system in which an engineer cannot ask “which conversations with more than five turns contained a failing tool sibling?” or find a numeric incident identifier buried in a permitted payload. Introduced in v0.6, these remain release tests for the OBSERVABILITY profile. The comparison covers tracing, monitoring and the evaluation workflows that consume traces. LangSmith also sells deployment, gateways and prompt engineering. A tracing comparison does not establish superiority across that suite. [LangSmith Observability](https://docs.langchain.com/langsmith/observability)

| v0.5 contract reviewed | Finding | v0.6 decision and evidence required |
|---|---|---|
| ING-01–05, ACK-01, EVT-01–05 | Retain exact evidence, scoped IDs, anonymous-delivery class and multiple facts per span. A DB primary-key upsert alone would lose competing observations. | Keep receipts append-only. Qualify Lance as the physical log under the same crash, conflict and post-erasure tests. See Part IV §1. |
| STO-01–06, PUB-01–02, SEC/OPS | Retain aligned releases, policy checks on old cuts, retention floors and physical purge. Add index-level absence evidence and explicit fresh-read cuts. | Every serving path declares the data, search and policy cuts it used. G1/G3 force owner loss and uncovered recent rows. |
| JSON-01–20, SCH-01–73, DWS-01–12 | Retain raw fidelity, strict type states, migrations, shadow generations and optional replica gates. A typed path index and document full-text index alone cannot prove same-value phrase semantics. | Preserve leaf boundaries and coverage for excluded rows, paths and analyzer limits. DWS remains optional. |
| BAT-01–04, SQL-01–03 | Latest-N, descendants and general SQL are insufficient as public interfaces. Thread selection, tree-existential filters, feedback correlation and explicit selections need contracts. | Q01–Q15 below are versioned comparator-facing capabilities. Optional Q16 specifies the framework investigation workflow. Offer a declarative request and a differential test for each. |
| STR-01–06, ML-01–05 | Retain repair ownership, bounded state, reproducible exports and delayed rewards. Add operational delivery to end users. | Versioned rules, feedback and evaluator results share the same correction ledger as dashboards and exports. |
| SCALE-01–05 and G0–G5 | 100k events/s and 1 PB define a production target. The old 2–5 second targets mix first-page reads with search and cannot establish competitive performance. | Keep the capacity/DR gate. Run a separate like-for-like comparative acceptance suite, including complete trees, searchable lag and cost. See Part V. |
| IMPL-01 and deployment | Rust code, an external HA metastore and a Rust-only optional profile remain coherent. v0.5 omits a released OSS MemWAL implementation and an Enterprise alternative. | Qualify an OSS-first single-ingest path before investing in a bespoke log. Procurement remains an operator choice. |

### 2. Public SmithDB query inventory

The seven workload families that LangChain identifies are point reads, interactive filters, text, JSON, tree predicates, threads and aggregation. The table expands those families into testable operations and adds the related public LangSmith interfaces. The sources establish distinct things: **DB** is a storage workload described by SmithDB engineering, **API** is a supported public product operation, and **product** is a workflow which can call several services. The inventory covers publicly documented tracing query types reviewed on 20 November 2026. Private physical plans and undocumented internal queries are unknown. Identifiers in the fourth column refer to Part IV §2. [SmithDB workload description](https://www.langchain.com/blog/introducing-smithdb) · [API migration](https://docs.langchain.com/langsmith/smithdb-sdk-migration) · [LangSmith OpenAPI](https://docs.langchain.com/langsmith/langsmith-platform-openapi.json)

| ID and public surface | What the caller can ask | Framework operation and release condition | Primary access path and correctness fixture |
|---|---|---|---|
| Q01 · DB/API · run by ID, many known IDs | Retrieve a projected run, use a set of known run IDs, resolve its project URL and fetch an attachment or body on demand. | `GetRun`, `QueryRuns(ids)`, authorized body read and deep link. Accept source-native IDs, v4, v7 and OTLP span IDs scoped by trace. | I02/I03/I15. Find an old random ID without a time hint. For conflicting source namespaces return a qualified key or an ambiguity error. Metadata reads fetch zero body bytes. |
| Q02 · DB/API · trace lookup and membership | Load a tree, enumerate the runs of one trace, or list only trace roots with projected trace-wide metrics. | `GetTrace`, `ListTraceRuns`, `QueryTraces`. Distinguish root-run values from trace-wide token/cost/first-token fields. Page by row and byte budget. | I02/I04/I05/I14. Compare a complete 200-run tree, a first page of a 100k-event trace and the fully paged result separately. Test late parents and a 7-day trace. |
| Q03 · DB/API · filtering and ordered pages | Search projected runs or traces by project, dataset/example, times, status/error, type, name, tags, IDs, usage, cost, metadata or feedback. Filter, project, sort, page and retrieve newest K. | `QueryRuns` and `QueryTraces`. Support authorized multi-project run search, explicit time range, tie-break key, and per-sort allowlist. Return the effective defaults. | I03/I05–I10/I13/I16. Indexed and scan results agree across page boundaries while a correction changes the next page at a newer release. |
| Q04 · DB/API · run/root/any-run predicates | Return a selected run based on itself, the trace root and/or a matching member. Select traces or threads using a contained run. A sibling can qualify the returned run. | Typed scopes and `EXISTS` semi-joins. A conjunction in a single any-run clause has one witness. Separate existential clauses may have different witnesses. Provide direct child/descendant operations separately. | I02/I04/I05. Test a qualifying sibling, two different nonqualifying witnesses, a root-only match and a hidden witness. One entity returned once. |
| Q05 · DB · JSON key/path | `json_key` selects by a path, including a documented prefix pattern. Query keys under input, output and metadata. | `PathExists` and `PathPrefix` with escaped path components and a declared array traversal policy. Empty objects, null, absent and an array element with that key have separate fixtures. | I08/I09. Include a key literally named `a.b`, a real nested path and both positive and negative predicates. |
| Q06 · DB · path-bound values | `json_key_search` binds term/phrase search to a path. Product metadata also permits numeric comparisons. | Separate `PathText`, `PathEquals<T>`, `PathRange<T>` and same-element predicates. Typed mode has no implicit conversion. | I07–I11. A term only in a neighboring path, or two halves of a phrase in different list entries, must fail. Compare numeric 10, string “10”, null, overflow and duplicate keys. |
| Q07 · DB/API · field and unqualified text | `search` over text or JSON values, fielded search and quoted phrases, bare terms, positive/negative matches and product wildcard operators. | Field mask, token, phrase, prefix, literal substring and wildcard are distinct AST modes. SQL and the search bar lower to named analyzer contracts. Exact retained-content mode can scan approved text. | I09–I12. Test “tool timeout” versus separated terms, prefix versus infix, URL, token 2,001, depth 31, a one-character value and Cyrillic. A literal hit cannot disappear on an uncovered fragment. |
| Q08 · DB/API · threads and conversations | List/filter threads, get turns within a thread, navigate to runs/messages and inspect first/last turns, usage, feedback, latency and errors. Combine a thread aggregate with a root or any-run predicate. | `QueryThreads`, `ListThreadTraces`, `GetThreadMessages`. Window-scoped thread statistics and lifetime statistics carry different labels. Default chronological turn order is stable. | I04/I13/I14. Overlapping turns, equal timestamps, missing thread markers, two projects reusing a thread ID and late relinking. A conversation is not assumed to be one trace. |
| Q09 · DB/API · aggregates, grouped stats, charts | Run stats, grouped run stats, statistics over one thread and across threads. Filter and group by time or dimension. Select counts, errors/rates, latency percentiles, tokens, costs and feedback. | `GetStats`, `GroupStats`, `GetThreadStats`, `GetProjectThreadStats` use the same AST as reads. Supply exact counts/decimals, currency, coverage, denominators and named quantile mode. | I13/I14. Drill through the plotted point to its matching population. Test a corrected charge, no-data window and run vs trace vs turn grain. |
| Q10 · API · dataset/experiment comparison | Query experiments by dataset and examples, per-experiment filters, comparative experiment, result projection and feedback sorting. | `QueryExperimentRuns` groups results by example and experiment, permits multiple repetitions, preserves missing cells, exports a pinned comparison. | I03/I13/I16. Compare two experiments across repeats, late feedback, ties, a missing run and revocation using the [expected comparison rows](#experiment-comparison-expected-rows). |
| Q11 · API · scoped shared reads | Read a shared run, query runs in a shared trace, resolve share state; shared thread header, messages stream, stats, turns, specific run and runs of a turn. | Revocable, expiring scoped-view capability with allowed projections and query shapes. The deployment can disable external sharing explicitly. | I02/I04/I13/I14/I15. A token for thread A cannot fetch sibling thread B; revocation invalidates an open stream and remaining cursor pages. |
| Q12 · API · user activity | List users ordered by recent matching completed root activity, with per-user counts, cost and tokens over a window. The public schema allows pending statistics and describes pagination drift. | `QueryUserActivity` pins the authorized population and statistics cut, reports unavailable/lagging metrics, suppresses erased identifiers. | I03/I14/I15. Insert a newer run between pages and verify each user from the original snapshot appears once. |
| Q13 · product/API · facets and investigation | Saved filters, shortcut counts, field discovery, validation, filtered drilldown, deep links and replay in message/turn/detail/trajectory views. | `ValidateFilter`, `FacetCounts`, saved views and trace inspector. Suggestions, counts, previews and highlighted witnesses share the caller's access scope. | I03–I14. Save/reopen a query, select a facet, follow evidence to the same release. Count hidden values as unavailable to the caller. |
| Q14 · product/API · AI-assisted search | Parse natural language into structured scopes/time and optionally evaluate a semantic condition over trajectory messages via a streaming API. | Gate `AI_SEARCH` separately. Return editable parsed filters, matched evidence, model/version, search coverage and budget. Support an opt-in authorized subagent trajectory projection. | Exact structured part uses Q03–Q09. Optional I17 retrieves candidates; measure retrieval and judge quality separately. Test a query whose only evidence is in a subagent. |
| Q15 · product/API · monitoring consumers | Alerts, online run/thread evaluators, feedback/annotation queue items/count/placement, automation rules, issue grouping and bulk trace export. | Monitor panel, feedback and annotation API, versioned rule/evaluator, audit trail, durable notification outbox and pinned export; issue discovery is a separately qualified product feature. | I13–I16 and committed changes. Redelivery, suppression, delayed scores and evaluator failure must be visible and reproducible. |
| Q16 · framework extension · investigation and regression export | Search failures, inspect a permitted witness and reproduce it as an ATIF example from the same pinned data. Group recurring failures when enabled. | MCP tools wrap governed APIs. Failure grouping and embedding-based search are independently advertised. | I02/I04/I08–I10/I15/I16, optional I17. Compare native and MCP results and cancel/retry an authorized export after a policy change. |

**Public interface details.** The v2 run query accepts project IDs or a reference dataset, projection, page size and cursor. A time-bounded project search and lookup by an already known trace are different operations. In particular the run-query migration removed the top-level `parent_run_id` argument, while the UI documents parent filtering and the dedicated trace-runs route supports tree reconstruction. The dedicated trace query selects roots, can restrict trace IDs and may return a trace aggregates object. Thread listings and the turns of one thread have different filter contexts. Publish these distinctions in the adapter; the native framework API is capability-compatible by intent and makes no wire-compatibility claim. [Run query](https://docs.langchain.com/langsmith/smithdb-sdk-migration-query-runs) · [Run retrieval](https://docs.langchain.com/langsmith/smithdb-sdk-migration-runs) · [Trace methods](https://docs.langchain.com/langsmith/smithdb-sdk-migration-traces) · [Thread methods](https://docs.langchain.com/langsmith/smithdb-sdk-migration-threads)

**Public routes checked.** The v2 families include `/runs/query`, `/runs/{run_id}`, `/runs/users/query`, `/traces/query`, `/traces/{trace_id}/runs`, `/threads/query`, `/threads/stats`, `/threads/{thread_id}/stats`, `/threads/{thread_id}/traces`, dataset experiment runs, public run/thread scopes and AI search parsing. The product also exposes run/group statistics, chart and queue reads, filter validation, project/version resolution and rule history. Queue administration, share creation and feedback writes are mutations with their own permission and delivery tests. Stats and UI methods with no public backend attribution are product requirements here. [Platform schema](https://docs.langchain.com/langsmith/langsmith-platform-openapi.json) · [Run stats SDK](https://reference.langchain.com/python/langsmith/client/Client/get_run_stats) · [Experiments](https://docs.langchain.com/langsmith/smithdb-sdk-migration-experiments) · [Feedback and sharing](https://docs.langchain.com/langsmith/smithdb-sdk-migration-feedback)

#### Query acceptance scenarios

Each row is an independent fixture. Unless specified otherwise, the reader can see project A, all named runs and their requested fields at sealed release R1. A hidden row is present in storage but inaccessible to this reader. R2 is a later release of the same project. A request at R1 after R2 still uses R1 data and current permissions. Lists below are ordered where the request specifies an order.

For each exact read, compare the public response with the expected values below and an independent scan of the authorized rows at the same release. Exercise the Lance-indexed path where applicable and the exact fallback with partial index coverage. Record the path taken. Compare scoped identities, values, order, page continuation and errors. For each additional field, operator or API variant advertised within a family, record the request and independently expected rows or error under the same fixture conventions. For a denied request, check that no protected data is delivered. Q11, Q14 and Q16 use their declared sharing, AI search and MCP profiles respectively. Approximate retrieval quality is scored separately against labeled data.

| Query | Input and request | Expected result |
|---|---|---|
| `Q01` · Point and batch lookup | Native run `a` has attachment `log` containing the three bytes `abc`. Run `b` has none. Get `a`, resolve its project link, list both known IDs in ID order, then fetch `a/log` under its scoped key. | Get returns `a` and its authorized attachment reference. The link reopens `a` in project A. The list returns `[a,b]`. Metadata reads fetch zero body bytes. Fetching the attachment returns `abc` and its recorded digest. |
| `Q02` · Trace tree and roots | Trace T has root `p` and child `c` with a parent edge to `p`. Another trace has root `z`. Page T in replay order, one node per page. List T's members and query roots restricted to T. | Pages contain `[p]` then `[c]`, with `p` as the parent of `c`. The member set is exactly `{p,c}` and the root query returns only `p`. Following the first cursor after compaction yields the same second page. |
| `Q03` · Latest 20 errors | In one project, source namespace and 24-hour window, visible errors `r01…r19` have distinct start times in that descending order. Two older native errors have the same start time and run ID `tie` in traces `a` and `b`. A hidden error is newest. At R2 the error in `a` is corrected to success. Request the first 20, then resume. | At R1 the first page is `r01…r19, a/tie` and the second contains only `b/tie`, including after R2 or compaction. A fresh R2 first page ends with `b/tie` and has no successor. The correctness pass projects trace IDs so the two tied rows can be distinguished. |
| `Q04` · Scoped witnesses | In trace T, child `f` failed calling Y and sibling `x` succeeded calling X. A hidden sibling failed calling X. At R2 a visible child `g` fails calling X. Query T for one member satisfying both predicates, then for two independent existential clauses. | At R1 the single clause returns no trace. The two clauses return T once with witnesses `f` for failure and `x` for X. At R2 the single clause returns T with witness `g`. |
| `Q05` · JSON paths | Run `a` has metadata `{"a.b":null}`, `b` has `{"a":{"b":1}}`, and `c` has `{}`. Request existence of the single literal key `a.b`, the nested path with components `a,b`, and the complement of that nested path. | The result sets are `{a}`, `{b}` and `{a,c}`. A null value counts as a present key. Enumerating paths below the component `a` finds the nested child only in `b`. |
| `Q06` · Typed values and same-leaf text | For rows `a,b,c`, the values at `output.n` are respectively number `10`, string `"10"` and null. At `output.msg` they have `["quota exceeded"]`, `["quota","exceeded"]` and `[]`. Query numeric `n >= 10`, string equality to `"10"` and the same-leaf phrase `quota exceeded` at `output.msg`. | The three ID sets are `{a}`, `{b}` and `{a}`. Incomplete postings for `a` still yield the phrase match through exact verification. |
| `Q07` · Fielded and full-content search | Authorized output text is `tool timeout` for `a`, `tool transient timeout` for `b`, and `ok` for `c`. Only `c` has `tool timeout` in a denied input field. Omit the output of `a` from index coverage. Use whitespace tokens, case-sensitive literals and complete retained-content semantics. | The output phrase `"tool timeout"` returns `{a}`. Both output tokens without adjacency return `{a,b}`. Token prefix `time` and the complete literal `imeou` across permitted fields each return `{a,b}`. The output wildcard `*transient*` with `*` as a sequence wildcard returns `{b}`. The complement of the output phrase returns `{b,c}`. |
| `Q08` · Conversations | Thread H has turns T1 and T2 at 09:00 and 10:00 UTC on the same day, one message per turn (`m1,m2`), and one error in T2. A hidden project reuses H. List threads containing an error, open H, then restrict its stats to 08:00–09:30. | The list returns project A's H once. Its turns are `[T1,T2]`, its messages are `[m1,m2]`, and lifetime counts are two turns and one error. The selected window has one turn and zero errors. |
| `Q09` · Grouped stats and drilldown | One five-minute bucket contains runs `a` (error, 10 ms, USD 2) and `b` (success, 30 ms, USD 3). At R2 correct `a` to USD 1. Request counts, error rate, cost and exact nearest-rank P95 by bucket, including the following empty bucket. Drill into the error count. | At R1 the bucket has count 2, errors 1, error rate 1/2, total USD 5 and P95 30 ms. The drilldown yields `[a]`. The empty bucket has sample count 0 and null P95. At R2 the populated bucket has total cost USD 4 with the same count, error rate and P95. |
| `Q10` · Experiments | Compare two experiments by example, order repeated runs by feedback, export the comparison and repeat after a score correction and revocation. | Match the [comparison rows below](#experiment-comparison-expected-rows) in both the read and the pinned export. |
| `Q11` · Shared reads | A read-only share grants the header, turns and messages of H with turns `t1,t2` and messages `m1,m2`. Thread J lies outside the share. Read H, open its message stream with page size one, request J, then revoke H's share. | Before revocation H has two turns in order and the first message is `m1`. J is denied. Revocation stops delivery before `m2`. The existing cursor and a fresh request with the revoked share both fail authorization. |
| `Q12` · User activity | Within the requested window, user A completed one root at 09:00 (4 tokens, USD 1) and B one at 10:00 (6 tokens, USD 2). At R2 A completes another at 11:00 (3 tokens, USD 1). List users by latest completed root, one per page. | R1 pages are B (1, 6, USD 2) then A (1, 4, USD 1), even when page two is read after R2. A fresh R2 query returns A (2, 7, USD 2) then B (1, 6, USD 2). |
| `Q13` · Saved view and facets | Visible runs `a,b` are errors tagged `net,io` respectively, and `c` is a success tagged `net`. A hidden error has tag `secret`. Validate and save the error filter, reopen at R1, facet by tag, and follow the `net` bucket. | Validation succeeds. The view returns `{a,b}`, the facet counts are `io=1, net=1`, and the R1 drilldown returns only `a`. Value suggestions and facet counts omit `secret`. |
| `Q14` · AI-assisted search | Ask for “failed runs today” with the clock fixed to noon UTC on 5 December 2026. Only `a` failed on that date, `b` succeeded and `c` failed the day before. Add the condition “a subagent reported a checksum mismatch.” Only `a` has that evidence in an opted-in subagent message `m`. | The editable structured filter selects `{a}` under the error predicate and the fixed date interval. With a deterministic test judge and exact retrieval over the labeled fixture, the variant returns `a` with evidence `m`, the pinned model version and the searched scope. Removing access to `m` removes that match. Score any approximate path against its declared recall target. |
| `Q15` · Monitoring, queue and export | Define a rule that fires when the error count exceeds zero and queues each matching run for review. At R1 only `a` failed. Its evaluator returns score 1. Redeliver the trigger, export the matching runs, then correct `a` to success at R2. | One logical firing, one winning score of 1 and one review item for `a` are recorded. Redelivery reuses the evaluation and action keys. The R1 export contains `[a]`. R2 has zero matching runs, one recovery transition and an empty fresh export. In a separate replay with an evaluator error, the audit records failure and the feedback score is absent. |
| `Q16` · MCP investigation | A tool attempt `a` in T timed out and is eligible for regression export. A hidden attempt has the same text. Find the timeout, open its witness and export the selected attempt twice with the same request token. | Native and MCP both return only `a` in T. Both exports resolve to the same authorized example and logical digest, and the retry returns the same job. Revoking access to T denies subsequent delivery from that job. |

##### Experiment comparison expected rows

At R1, dataset D contains examples `x,y,z`. In experiment A, example `x` has runs `a1,a2` with feedback scores 1 and 2, `y` has no run, and `z` has `az` with score 3. In experiment B, `x` has `b1` with score 2, `y` has `b2` with score 0 and `z` has no run. At R2 a late correction changes `a1` to 2. After R2 is published the reader loses access to example `z` and its runs.

Request example IDs ascending and experiment columns A then B. Within each cell request feedback score descending, nulls last, then run ID ascending. Each cell below contains ordered `(run ID, score)` pairs. An empty list means the example is visible and that experiment has no run for it.

| Data release and current grant | Expected rows in order · example, A, B |
|---|---|
| R1, reader can see all examples | `x: [(a2,2),(a1,1)], [(b1,2)]` · `y: [], [(b2,0)]` · `z: [(az,3)], []` |
| R2, same grant | `x: [(a1,2),(a2,2)], [(b1,2)]` · `y: [], [(b2,0)]` · `z: [(az,3)], []` |
| Fresh R1 read after revocation | `x: [(a2,2),(a1,1)], [(b1,2)]` · `y: [], [(b2,0)]` |
| Fresh R2 read after revocation | `x: [(a1,2),(a2,2)], [(b1,2)]` · `y: [], [(b2,0)]` |

Reopen R1 after the late correction using a fresh authorized request. Its scores and repetition order still match R1. Revoking `z` invalidates the old cursor. A new comparison or export at either release omits the entire `z` row.

### 3. Filter grammar, completeness and workbench

| Surface | Public behavior to cover | Platform requirement |
|---|---|---|
| Scope | Runs support selected-run, root and any-run filters. Traces support root and any-run. Threads support thread, root and any-run. | Bind the entity and witness scope in the AST before optimization. Only visible members can act as witnesses. Use a bucket-independent trace or thread identity across the requested time range. |
| Grammar | UI equality, negation, wildcard, term/phrase match, exists/missing, numeric/time comparisons, inclusive/exclusive/mixed ranges, Boolean grouping and escaping. API comparators include `eq`, `neq`, `gt`, `gte`, `lt`, `lte`, `like`, `notlike`, `has`, `search`, `in`, `and`, `or`. | Publish a field × operator × scope schema. Parse UI and API dialects independently. In compatibility mode use field-specific case and wildcard rules. Reject unsupported combinations with the offending field/operator; preserve parentheses and quoted literal stars. |
| Run fields | Name/type/status/tags and IDs, parent, attributed user, timestamps/first token, duration, attachment names, input/output/error, metadata paths, token and cost totals/details. | Distinguish wall-clock first token from time-to-first-token; retain pending, interrupted, unknown and sampled states. Govern names of attachments separately from their actual bytes. |
| Thread and feedback | Thread ID, turns/errors, duration, latency P50/P99, tokens/cost and details. Feedback supports key, score, value, comment, source and error with a narrower thread predicate set. | Feedback clauses bind one feedback record, its subject grain and revision. Support existence without a score. Quantiles identify sample count and population. Expose thread lifetime and selected window. |
| Text and JSON | SmithDB documents path existence, path-bound text and unqualified value search. The UI distinguishes quoted phrases, key paths and token search. Public UI token coverage is capped, including 2,000 retained distinct tokens per indexed field and depth 30. Its text exclusions include numeric-only tokens and URLs; key-path indexing is separate. | Maintain distinct `indexed_text` and `complete_literal` modes. Return the analyzer, field allowlist, caps, truncation reasons and scanned/unscanned coverage. A complete query must check retained authorized candidates or return a budget error/resumable job. Record unavailable evidence separately. |
| AI search and rankings | The UI can apply structured filters plus semantic trajectory matching, with documented restrictions on AI conditions, subagent contents and aggregate statistics. | Return matched evidence and candidate population. Never call semantic results exhaustive from ANN alone. Compare precision/recall against human labels; require explicit permission for model access. |

The product's SDK `like` on content may match separate words, while the engineering article illustrates token-position adjacency. Provide separate test vectors for each grammar and analyzer version. Internal FST support for automaton walks does not establish a public regex or fuzzy-filter API. Read the product-visible limits from the product docs and the storage algorithms from the engineering posts. [Current filter UI](https://docs.langchain.com/langsmith/filter-traces) · [API grammar](https://docs.langchain.com/langsmith/trace-query-syntax) · [SmithDB search layout](https://www.langchain.com/blog/full-text-search-in-smithdb-designing-an-inverted-index-for-object-storage) · [SmithDB search execution](https://www.langchain.com/blog/full-text-search-in-smithdb-constructing-and-querying-our-inverted-index-pt-2)

**MON-01 — Investigator workflow.** A user opens an alert, sees the metric definition and population, selects a failing thread, inspects a causal graph or chronological turn view, finds the actual matching payload leaf, and attaches feedback or exports a permitted example. Persist the release and query definition on each link. The graph shows partial traces, dangling links and stable navigation to subagents; the API and inspector must return identical evidence under the same identity. Test the complete workflow with an investigator and a restricted reviewer. [Trace views](https://docs.langchain.com/langsmith/view-traces) · [Thread grouping](https://docs.langchain.com/langsmith/threads)

**MON-02 — Monitoring and feedback.** Publish time-bucketed throughput, success/error counts and rates, latency/TTFT distributions, usage and cost by currency/model, feedback by version and missing-data counts. Support saved charts, groups, comparable baselines, minimum samples, denominator filters, no-data policy and links to matching runs. Align alerts on committed metric revisions; emit transitions for firing, recovery and subsequent corrections. A retry carries a stable notification key. Receivers can deduplicate external effects; delivery attempts and terminal failures remain visible. [Dashboards](https://docs.langchain.com/langsmith/dashboards) · [Alerts](https://docs.langchain.com/langsmith/alerts)

**MON-03 — Evaluators and rules.** A **rule revision** fixes its typed predicate, trigger, sampling policy/seed, evaluator and model configuration, allowed inputs and output/action contract. The scheduler creates a distinct **evaluation run** for each eligible window or trigger. At its start, freeze the exact release/cut, input keys and dependencies, watermark, reconciliation status, evaluation scope and invocation specification. A continuing rule advances to subsequent eligible releases. A historical backfill pins its requested release. Derive the job key from tenant, rule revision, trigger instance, subject/window, input cut and invocation-spec digest. Retries reuse that key across attempts. Persist the winning output, invocation ID, model revision, attempt history and authorized evidence. A late correction schedules a new run linked to the superseded result. The durable outbox keys effects by evaluation, action and transition, so retries deduplicate and a correction or retraction has its own identity. Isolate the rule workload, rate-limit expensive evaluations and write feedback with provenance and a deterministic job key. Implement webhook, annotation queue and dataset actions with a durable outbox. A recorded evaluation failure is distinguishable from a zero score. Qualify issue clustering and evidence-backed investigation separately, using labeled incidents and human review of suggested changes. [Rules](https://docs.langchain.com/langsmith/rules) · [Evaluator types](https://docs.langchain.com/langsmith/evaluation-types) · [LangSmith Engine](https://www.langchain.com/blog/how-we-built-langsmith-engine-our-agent-for-improving-agents)

##### MCP investigation and optional failure groups

Q16 is a framework investigation workflow. `MCP` exposes capability discovery on `/mcp` and invokes the existing governed APIs under the caller's effective identity. Bind the session to a negotiated protocol version. Return each result's cut, permitted projection, pagination limits and terminal status. Support cancellation and reauthorization. The gateway defines five tool contracts.

| Tool | Existing operation or result |
|---|---|
| `query_runs` | Scoped run filter, total order and cursor through Q03. |
| `get_trace_tree` | Q02 tree with an explicit node/byte budget and permitted links. |
| `search_payload_literals` | Q05–Q07 exact field/path search with full authorized residual verification. |
| `get_failure_clusters` | Optional `FAILURE_GROUPS` result with policy-scoped counts, trend and witness run IDs at the same cut. Advertise this tool only when the separate group capability has passed. |
| `export_atif_regression_suite` | Authorized, idempotent export job pinned to selected witness revisions, with receipt, cancel/status and logical digest. |

`FAILURE_GROUPS` is independently accessible through the native API. Version the eligible error/timeout/evaluator population, model, dimension, distance, threshold, ordering and deterministic tie rule. An optional Lance HNSW index proposes neighbors. A versioned assignment rule selects a cluster or creates one, records stable group IDs, and defines split, merge and retraction lineage. Partition or recompute groups for the caller's authorized population before returning counts, labels or witnesses. A changed policy, embedding model or membership must invalidate affected projections. Measure labeled accuracy, false groupings, stability after rebuild, lag, cost and time to a correct diagnosis. LangSmith offers both MCP and Insights. The comparison uses equivalent investigation tasks. [LangSmith Remote MCP](https://docs.langchain.com/langsmith/langsmith-remote-mcp) · [LangSmith Insights](https://docs.langchain.com/langsmith/insights)

**Acceptance · Product, query and governance, G4.** Run “find recurring tool timeouts → open permitted witness spans → export regression examples.” Compare IDs and export digests across MCP and the native API, including after revocation. Evaluate cluster quality on labeled failures, false groupings, stability after rebuild, time to diagnosis, lag and cost. Compare like-for-like outcomes with LangSmith.


## Part IV — LanceDB-first technical design

### 1. What can run on open-source Lance

**Decision.** Retain Lance MemWAL as a journal candidate subject to the per-request position, replay and collection gates. The MVP selected the segment journal after the pinned-version trial in Part II §4.3. Use Lance tables for versioned storage and indexed reads with either journal. An OSS Rust deployment can assemble the hot path from Lance primitives. An operator willing to license a managed cluster can trial the Enterprise Realtime Engine. The engine published on 18 November 2026 is an Enterprise offering. The public repositories for Lance and embedded LanceDB identify Apache-2.0 licenses. In particular, the released `lance` 14.0.3 Rust crate exposes actual MemWAL implementation code. The project labels its evolving on-disk MemWAL specification experimental. A source release, a supported deployment and a benchmark are three different pieces of evidence. [Enterprise announcement](https://www.lancedb.com/blog/lancedb-real-time-engine) · [Lance release](https://docs.rs/crate/lance/14.0.3) · [Lance source and license](https://github.com/lance-format/lance) · [LanceDB source and license](https://github.com/lancedb/lancedb)

| Role | OSS deliverable available now | Enterprise offering | What we own and must prove |
|---|---|---|---|
| Streaming ingestion | In `lance::dataset::mem_wal`, `ShardWriter`, `ShardWriterConfig`, a durability watcher, fenced WAL appender, `WalTailer` and shard manifests. Durable and buffered write modes exist. Arrow batches feed the writer. | The Realtime Engine manages shard placement, recovery, backpressure, live indexes and background maintenance. The vendor describes object-store durability before ACK. | Native/OTLP intake, authenticated namespaces, capture policy, idempotent receipt lookup, admitted blob proof and a recoverable retained cursor. The OSS deployment owns shard routing and maintenance. LIVE_MEMWAL additionally needs recoverable live read cuts. [Rust module](https://docs.rs/lance/latest/lance/dataset/mem_wal/) · [Writer API](https://docs.rs/lance/latest/lance/dataset/mem_wal/write/struct.ShardWriter.html) · [Enterprise engine](https://www.lancedb.com/blog/lancedb-real-time-engine) |
| Storage and maintenance | Lance base versions, manifests, fragments, data files, indexes, deletion information, transactions and MemWAL generations. The format describes SSTable compaction, primary-key sidecars and GC. | Enterprise coordinates distributed compaction, index catch-up and GC. | Publish raw evidence, revisions, coverage and release roots. Schedule compaction through Lance and issue a deletion permit only after consumer/recovery floors, pins, erasure, holds and physical fencing pass the protocol below. Inspect remaps across hot and sealed generations. [Transactions](https://lance.org/format/table/transaction/) · [MemWAL design](https://lance.org/format/table/mem_wal/) |
| Single-table reads | Embedded LanceDB serves filtered/projected retrieval, FTS and vector queries. Lance exposes `LsmScanner`, `ShardSnapshot` and MemTable scanners. The release's maintained hot index configuration is narrower than the catalog of sealed types and must be tested per operation. | Realtime Engine can search MemTables, SSTables and the base with selected live indexes. | CORE serves sealed tables. For LIVE_MEMWAL supply the OSS hot-shard access bridge and per-split cut, policy and coverage enforcement. Prove queries made from a different process see the promised cut over owner movement. [Embedded Rust table](https://docs.rs/lancedb/latest/lancedb/table/struct.Table.html) · [Rust MemWAL](https://docs.rs/lance/latest/lance/dataset/mem_wal/index.html) |
| SQL joins, aggregates, distributed jobs | Register pinned Lance datasets with a Rust DataFusion `SessionContext` using `lance::datafusion::LanceTableProvider`. The local LanceDB connection's remote SQL method returns `NotSupported`. | Remote SQL is an available execution path. Query identifiers and supported features must be checked through the selected client/service. | Own the Flight SQL contract, logical views, per-snapshot bindings, approved UDFs, policy, query budgets and portable resumable cursors. Use an LSM-aware provider for live reads. Feed continuous jobs from the retained journal frontier. [Lance DataFusion integration](https://lance.org/integrations/datafusion/) · [Rust connection SQL API](https://docs.rs/lancedb/latest/lancedb/connection/struct.Connection.html) |
| Atomic publication | Lance commits are per table. Lance Namespace separately specifies an atomic batch of metadata operations, including table-version operations. | Probe the chosen namespace and deployment for supported transactions and exact snapshot reads. | A grouped version update alone does not fence stale workers or atomically attach our policy, dependency cut, repair owners and receipt frontiers. Use one release head or prove the backend implements all its preconditions. [Namespace batch contract](https://lance.org/format/namespace/operations/models/BatchCommitTablesRequest/) |

**Concrete version constraint.** The published LanceDB Rust v0.41.0 workspace pins `lance = "=14.0.2"` and declares Arrow 58 and DataFusion 54. The separately inspected OSS MemWAL documentation is for Lance 14.0.3. Start the dependency spike with the database's exact pin, compare the needed writer/scanner APIs at that version, and run the 14.0.3 storage trial in an isolated worker if needed. Use versioned Arrow IPC/RPC across that boundary. CI rejects unreviewed duplicate Arrow/DataFusion families in one data path. No compatibility claim rests on combining two “latest” documentation pages. [LanceDB v0.41.0 workspace dependencies](https://github.com/lancedb/lancedb/blob/v0.41.0/Cargo.toml) · [Lance release history](https://docs.rs/crate/lance/14.0.3)

**Re-verification, 22 November 2026.** `lance` 14.0.1 and 14.0.2 were found on docs.rs, and an independent release summary confirms that LanceDB v0.41.0 builds on Lance 14.0.2. That pass left the 14.0.3 crate-page check open. Stage D subsequently built and exercised the pinned 14.0.3 writer and independent reader. [Stage D trial](Agent_Trajectory_MemWAL_Trial_v0.1.md) The MemWAL specification is still titled experimental, and its public type names changed across recent majors (region, then shard, then sharding), so a pin fixes names as well as behavior. Pin `data_storage_version` to a stable value for every writer, as the Lance README advises for mixed-version deployments, and never write production data with the `next` format alias. Budget an upgrade lane with on-disk MemWAL compatibility fixtures before any upgrade of a deployment that holds unflushed WAL.

The vendor reports **52 ms median from a durable S3 write to visibility to a second client** on its benchmark. Its four-node throughput figure used four separate tables, and active index selection affected the ingest rate. Neither number is a tracing-platform SLO. Measure request start → durable receipt, receipt → exact run visibility, receipt → indexed visibility and receipt → reconciled aggregate separately. [Realtime Engine benchmark and topology](https://www.lancedb.com/blog/lancedb-real-time-engine)

#### Admission and visibility protocol

1. Authenticate and classify before persistence. Pin the capture rules, assign a receipt incarnation/partition and immutable row identity, and durably finalize each allowed blob generation and digest. Stage permitted original frame bytes, mapping failures and a scoped request token/digest. Assign a fresh receipt identity to independent anonymous actions.
2. A single fenced admission owner per partition reserves a contiguous logical batch sequence, token and expected digest in HA metadata. A retried token resolves to its existing reservation or result. Intent rows consume bounded leases/quota; store the permitted source body durably before reporting success. Append to the receipts table through a durable `ShardWriter::put` or await its durability watcher. Prohibit a buffered return from satisfying ACK-01. **Do not key raw rows by run ID.** Use `(incarnation, partition, batch_seq, ordinal)` or its collision-free encoding. Repeat only the same logical batch/ordinal after matching digest; preserve independent receipt attempts as the public contract requires.
3. Resolve any uncertain write against the immutable coordinates and digest; the current receipt owner fences the old writer. Register the verified stored batch and blob manifest, close the next contiguous admission frontier, then reply. A physically visible unregistered row is staging. The published frontier bounds eligibility. A membership map or sealed publication proof identifies the accepted ordinals within that bound. If a reservation cannot be completed, record a durable aborted slot with no accepted events before advancing over it. Kill the owner before/after put, verification, registration and reply. Quarantine conflicting retries and never reuse an aborted slot. This is an idempotent publication protocol across stores, not a distributed transaction.
4. Separate **physical WAL entry positions**, **in-process batch positions** and **public receipt sequence/ordinal**. One physical flush can group several writes. Persist a verified coverage map from public ranges to recoverable WAL positions or sealed receipt rows. Follow `WalTailer` while entries exist; after storage GC replay the immutable receipts table/range directory under that map. Validate continuous, ordered, gap-free recovery with overlapping fast and sealed input. Never use a shard's best-effort last-seen position as an acceptance oracle. [WAL positions, reader and GC rules](https://lance.org/format/table/mem_wal/)
5. CORE serves the sealed or materialized release selected by the catalog. For `at_least(V)`, wait for its input and derived frontiers to cover the request, subject to its deadline. The optional active-tier path must execute the receipt-cut contract below on every participating operator and support pinning/recovery across pages. [MemWAL reader consistency](https://lance.org/format/table/mem_wal/#reader-consistency)
6. If durable admission, replay or fence-preserving bounded collection fails, select the Part II §4 object-plus-catalog segment journal. If active-tier read enforcement, recovery or cost fails, keep committed reads on sealed releases. Record both decisions independently in the deployment manifest. Migrate at a fenced frontier with overlap comparison and a reversible read alias. Enterprise may supply writer/maintenance services after passing the same contracts.

#### Committed reads and the optional live MemWAL profile

**CORE read contract.** Every query for committed data opens a catalog-published, sealed or materialized release. The publisher constructs it from registered receipt rows and the declared dependencies. For `as_of(R)` open exactly R. For `at_least(V)`, choose a dependency-compatible release whose per-partition input positions cover V in the correct partition incarnations and whose requested derived tables have processed those positions. A repair-sensitive query must also meet its required reconciliation level. Wait up to the request deadline or return `CUT_UNAVAILABLE`. Return the chosen release and reuse it for all pages. A preliminary subscription identifies its mode on every result. Hot MemWAL ingestion can serve CORE through the sealed release path.

**LIVE_MEMWAL** adds committed reads of active generations only for qualified operator and deployment combinations. A serialized `ReceiptCut/v2` accompanies each single-domain scan split. For a multi-domain statement, each split receives its relevant domain cut plus the enclosing `ReceiptCutSet/v1` digest. The catalog identifies every immutable descriptor by digest. The following single-shard example abbreviates physical IDs.

```json
{
  "type": "ReceiptCut/v2",
  "domain": "tenant-A/project-B",
  "release": "R42",
  "dataset_versions": {"receipts": 17, "trace_edges": 9},
  "dependencies": [{"dataset": "trace_edges", "release": "E9",
    "processed_receipt_vector": [{"partition": "s0", "incarnation": 2, "next_batch_exclusive": "102"}]}],
  "routing_epoch": 7,
  "policy_fingerprint": "policy-6",
  "shards": [{
    "id": "s0", "incarnation": 2, "writer_epoch": 12,
    "manifest_version": 31, "sstable_generations": [4, 5],
    "wal_cover": {"first_inclusive": 71, "last_inclusive": 73},
    "memtable": {"generation": 6, "end_row_exclusive": 89, "recovery_ref": "materialization-9"},
    "next_batch_exclusive": "102",
    "registration_map": "reg-root-42", "abort_map": "abort-root-42",
    "index_coverage": "index-root-42"
  }]
}
```

**Multi-domain composition with `ReceiptCutSet/v1`.** Authorized multi-project live queries pin an immutable ordered set of complete per-domain cuts. Entries are canonically ordered by domain ID; duplicate domains, ambiguous operand routing and missing required domains are invalid. Each entry references a complete immutable `ReceiptCut/v2` by handle and digest, so its dataset versions, dependencies, receipt vectors, shard proofs, routing epoch and policy fingerprint cannot be replaced after binding. The entry-level routing/policy fields are planning hints and MUST equal those in the referenced cut; a mismatch invalidates the set. The catalog computes `set_digest` over the canonical set contents. The execution ticket additionally carries a `statement_digest` over the normalized statement and canonical set. Each scan split receives `set_digest`, `statement_digest` and only its relevant domain cut; it cannot substitute another domain's frontier or policy.

```json
{
  "type": "ReceiptCutSet/v1",
  "set_id": "CS42",
  "domains": [
    {
      "domain": "tenant-A/project-B",
      "cut": "C42",
      "cut_digest": "sha256:4bd7…c91e",
      "routing_epoch": 7,
      "policy_fingerprint": "policy-6"
    },
    {
      "domain": "tenant-A/project-C",
      "cut": "C107",
      "cut_digest": "sha256:81a2…0f44",
      "routing_epoch": 3,
      "policy_fingerprint": "policy-9"
    }
  ]
}
```

The planner proves exact, non-overlapping domain coverage for every logical operand and maps every physical scan split, witness search and page source to exactly one entry; joins and aggregates consume only the resulting domain-qualified streams. Per-domain eligibility filtering precedes revision folding, irreversible top-K, aggregation, snippets and page boundaries; cross-domain ordering then merges eligible bounded streams using the statement's total order. Result metadata returns `set_digest`, `statement_digest` and every domain's release and processed receipt vector. Unequal domain frontiers are valid and explicit. The set is an atomic *descriptor lookup* over independently published cuts, not evidence that those domains committed at one globally serializable instant.

If any required cut, dependency, pin or physical proof is unavailable, the executor uses a verified equivalent sealed materialization for that domain or returns `CUT_UNAVAILABLE` for the statement. It MUST NOT silently drop the domain, advance only the available domains, or return a partial answer labelled exact. Signed cursors bind the set and statement digests, all participating policy fingerprints, predicate and ordering. A revocation or policy change in any participating domain invalidates the cursor and in-flight delivery; the client must submit a fresh authorized query and receive a newly pinned set rather than continue the old pages.

##### Canonical form and digests for cut descriptors

`cut_digest`, `set_digest` and `statement_digest` are compared by independent processes, so their inputs MUST be reproducible byte for byte. v0.11 required lossless round trips without fixing a serialization.

- **Canonical bytes.** Serialize the descriptor with the JSON Canonicalization Scheme (RFC 8785): UTF-8, lexicographically sorted member names, no insignificant whitespace and no duplicate members. Sequence numbers remain canonical unsigned decimal strings, as the coordinate convention below requires. A descriptor containing a non-integer JSON number, or an integer outside ±(2^53 − 1), is invalid. Arrays keep their specified order: `shards` by shard ID, dependency vectors by partition then incarnation, cut-set `domains` by domain ID.
- **Digest.** `digest = SHA-256(type_tag || 0x00 || canonical_bytes)`, rendered as `sha256:` followed by lowercase hexadecimal. `type_tag` is the ASCII `type` value, for example `ReceiptCut/v2`, which separates descriptor kinds and versions. `statement_digest` hashes the tag `Statement/v1`, the normalized statement text and bound-parameter types under the published dialect revision, and the `set_digest` or `cut_digest` it binds.
- **Outside the digest.** The handle (`C42`, `CS42`), pin owner, pin expiry and audit fields live in the catalog pin record. Re-pinning or extending a pin does not change the digest. Changing any covered field creates a new descriptor.
- **Bounds.** A deployment publishes the maximum number of domains per `ReceiptCutSet/v1` and of shards per `ReceiptCut/v2` in the capability view. A statement exceeding either bound fails at bind time with a capability error; it does not degrade to a partial set.

**Acceptance · Rust platform and QA, G0.** Add golden canonical bytes and digests for the single-shard, two-shard and two-domain fixtures to `trajectory-conformance`. A second implementation of the canonicalizer MUST reproduce them. Reordered members, added whitespace and a renamed handle leave the digest unchanged. A changed frontier, policy fingerprint or proof reference changes it. A duplicate member or a floating-point number is rejected. [RFC 8785](https://www.rfc-editor.org/rfc/rfc8785)

**Public coordinate convention.** Public receipt positions refer to zero-based logical batches in one tenant/project, partition and immutable incarnation. A receipt names an individual `(batch_seq, ordinal)`. All v2 cut, dependency and reconciliation vectors use **next batch exclusive**. A component with `next_batch_exclusive = N` covers resolved sequences in `[0,N)`. Zero denotes an empty prefix. A resolved slot can be registered or terminally aborted. Only the registered ordinals in its membership map contribute rows. A pending slot blocks advancement over it. Serialize logical sequence numbers as canonical unsigned decimal strings in JSON and checked unsigned 64-bit integers in Rust/Arrow. Reserve the last sequence value for end-bound representation and rotate incarnation before exhaustion.

For the same dependency domain and incarnation, a reader meets a requested vector when every requested component's exclusive bound is at least the requested value and every required projection has processed that cut at the requested reconciliation level. Convert a valid accepted receipt at sequence `s` to a requested bound of `s + 1` using checked arithmetic. A client resolving an aborted token gets `ABORTED`. A caller may still wait for a processing barrier covering the aborted slot. Compare different incarnations only through a catalog-published, pinned old-cut-to-new-cut mapping for all affected partitions. Without a proven mapping use the retained original cut, wait until the deadline or return `CUT_UNAVAILABLE`. Physical WAL offsets and MemTable row boundaries keep their specifically named units and cannot be substituted into a receipt vector.

**Compatibility.** The v0.7 proposed v1 descriptor used an inclusive receipt frontier and a dependency field named `processed`. Convert an explicitly inclusive resolved sequence to exclusive by adding one. Resolve a legacy dependency against the pinned release metadata that identifies its unit and convention. Where that proof is unavailable use the equivalent sealed materialization with verified coverage, or reject the descriptor. Keep any already-issued, supported v1 cursor pinned to its original interpretation and version for its advertised lifetime. Never apply a v2 numeric interpretation to unknown v1 data.

| At release R42, fixture partition s0 incarnation 2 | Expected response |
|---|---|
| Accepted receipt 100, aborted slot 101, pending 102 and physical bytes at 103 | Receipt 100 requests bound 101. A sealed input and its required projection both at 102 satisfy it. Committed reads omit slots 101–103. |
| Processing barrier through 101 | Requests bound 102. A derived projection still at 101 must wait even if the source is at 102. An aborted token lookup stays terminal. |
| Barrier through 102 | Requests bound 103. Wait or return `CUT_UNAVAILABLE` at deadline while 102 is pending. Durable bytes at 103 cannot advance the resolved prefix. |
| Same partition label, newer incarnation with numeric bound 999 | The value is incomparable until the catalog proves the old dependency was covered. Repeat from a fresh reader after resharding and verify the original pinned page. |

The registration map resolves scoped sequence **and ordinal** to accepted rows, immutable receipt digests and verified physical coverage. Reservation, abort and unregistered rows yield no accepted ordinals. A registered ordinal can qualify only if its batch sequence is strictly below the exclusive bound, even if later bytes are durable. The descriptor pins the base and derived dataset versions, shard membership, uncompacted SSTables and their visibility masks, recoverable WAL positions or an equivalent sealed materialization, and the active generation's row boundary. Physical WAL offsets and public receipt sequences have separate namespaces. For sealed sources omit hot-only fields and supply the immutable release's selection proof. Recheck current authorization and deletion policy on execution and on each page. Fail closed on expired pins, unsupported descriptor versions or unrecoverable gaps.

**Physical enforcement.** The gateway passes the cut digest—and, for multi-domain execution, the enclosing set and statement digests—to the Lance/DataFusion provider and any remote executor. First identify rows admitted by this cut. Resolve visible revisions and deletions within that population, then enforce current row/field access before a row contributes to a public result. Push the selection into scans, point reads and per-tier FTS/vector candidate lookup, or enumerate adequate candidates and perform exact residual evaluation. Filter before an irreversible top-K, witness selection, aggregation, snippet or page boundary. A hidden high-scoring row cannot occupy the last result slot or influence a count. Exact searches must replenish candidates or scan uncovered eligible rows. Approximate vector queries expose their recall semantics and enforce the same visibility mask. Signed cursors bind the cut digest, policy fingerprint, predicate and ordering. `EXPLAIN` identifies each split's eligibility operator or equivalent sealed proof.

**Adversarial fixture.** In one partition, slot 100 is registered, slot 101 is aborted, slot 102 is durable with an unresolved reservation, and a later slot 103 already has bytes. Seed an earlier eligible row for page two. Give 102 the highest text score and a newer revision of a key visible at 100. Resume an old writer with a late append. From another process compare point reads, phrase/vector results, scoped witnesses, newest-first pages, counts and snippets with an independent oracle. Read page one before compaction, then move ownership and resume page two under the same cut. For exact operators compare ordered IDs and values. For approximate vector search check every returned ID, authorized counts and the declared recall target against an exact eligible-vector oracle. The hidden rows neither qualify nor suppress an eligible result. Repeat after legitimately registering 102 in a newer cut.

##### Live visibility and preliminary trace delivery

`LIVE_MEMWAL` is granted per operator, deployment and backend. Test point lookup, tree reconstruction, lexical search, top-K and aggregates individually. A reader resolves per-partition incarnation and exclusive frontier, accepted ordinals, current suppressions, derived input vectors and recoverable generation references before a row contributes to any fold or result. An unavailable proof is distinct from exclusion. If the retained cache lacks an earlier eligible revision, reopen its pinned authoritative source. An NVMe admission backend must prove its own reconstructible hot view to advertise live reads.

`PRELIMINARY_STREAM` exposes a separately authorized, explicitly preliminary/non-authoritative WebSocket subscription. Start with a registered receipt and safely decoded, policy-filtered change. Fast delivery can precede projection publication. An update carries `subscription_id`, stream epoch, sequence, event/change ID, revision and `kind=preliminary`. A correction names the replaced revision. A `reconciled` marker names the covered sequence and a committed cut. After a gap, bounded-queue eviction or epoch change, emit `resync_required` and allow the client to fetch an authorized committed snapshot, then subscribe from its barrier. Deduplicate retransmissions by stream epoch and sequence. Recheck policy on each delivery, fence old producers on ownership transfer, and terminate a revoked subscription. The stream and live SQL can be enabled independently.

**Acceptance · Storage and query, G1/G3.** Use two shards at different frontiers, an aborted ordinal, a hidden newer revision, compaction and a paused old writer returning after garbage collection. A second process must reproduce the sealed reference result for the same cut. Disconnect the stream, revoke access and reconnect. Check gap reporting, reconciliation and current permissions independently of SQL.


**Two-shard conformance fixture.** The following symbolic manifest IDs resolve to immutable test objects. On s0 accept batch 100 ordinal 0, abort 101, and leave 102 unresolved. On s1 register batch 7 with ordinal 0 accepted and ordinal 1 rejected. Include both accepted rows. A second client must exclude the rejected ordinal and every unresolved row, even if physical bytes exist. The visible set survives compaction and transfer. In a negative case remove the s1 proof object and its equivalent sealed materialization. An exact committed query then returns `CUT_UNAVAILABLE`.

**Two-project cut-set adversarial fixture.** Pin project B at this fixture's R43 two-shard cut and project C at an independently published cut with a lower frontier and its own incarnation map. In B retain the abort hole at 101 and unresolved 102. In C place the globally highest-scoring row beyond its pinned frontier, plus an older eligible row that belongs on page two. Execute point/filter/search witnesses, counts and newest-first pages through `ReceiptCutSet/v1`; compare with independent per-domain sealed oracles followed by the same total-order merge. Result metadata must expose both unequal vectors, and no hidden row may influence a witness, aggregate or page. Remove C's proof and sealed fallback: the exact statement returns `CUT_UNAVAILABLE`, not B-only partial results. Read page one, revoke only C, and verify that the old cursor and further delivery fail. A fresh query by a still-authorized principal pins a new set; it cannot resume the revoked cursor.

```json
{
  "type": "ReceiptCut/v2",
  "domain": "tenant-A/project-B",
  "release": "R43",
  "dataset_versions": {
    "receipts": 18,
    "trace_edges": 10
  },
  "dependencies": [
    {
      "dataset": "trace_edges",
      "release": "E10",
      "processed_receipt_vector": [
        {
          "partition": "s0",
          "incarnation": 2,
          "next_batch_exclusive": "102"
        },
        {
          "partition": "s1",
          "incarnation": 4,
          "next_batch_exclusive": "8"
        }
      ]
    }
  ],
  "routing_epoch": 8,
  "policy_fingerprint": "policy-6",
  "shards": [
    {
      "id": "s0",
      "incarnation": 2,
      "writer_epoch": 12,
      "manifest_version": 31,
      "sstable_generations": [
        4,
        5
      ],
      "wal_cover": {
        "first_inclusive": 71,
        "last_inclusive": 73
      },
      "memtable": {
        "generation": 6,
        "end_row_exclusive": 89,
        "recovery_ref": "materialization-9"
      },
      "next_batch_exclusive": "102",
      "registration_map": "reg-root-42",
      "abort_map": "abort-root-42",
      "index_coverage": "index-root-42"
    },
    {
      "id": "s1",
      "incarnation": 4,
      "writer_epoch": 3,
      "manifest_version": 12,
      "sstable_generations": [
        2
      ],
      "wal_cover": {
        "first_inclusive": 19,
        "last_inclusive": 22
      },
      "memtable": {
        "generation": 3,
        "end_row_exclusive": 10,
        "recovery_ref": "s1-materialization-9"
      },
      "next_batch_exclusive": "8",
      "registration_map": "s1-reg-8",
      "abort_map": "s1-abort-8",
      "index_coverage": "s1-index-8"
    }
  ]
}
```


#### Reservation recovery, collection and schema changes

**Terminal abort.** Within the native token lookup horizon, resubmitting a confirmed aborted token and matching digest returns the recorded `ABORTED` disposition. A different digest returns conflict. After a confirmed abort, the client may submit under a fresh token and sequence. After an unknown outcome, resolve the original token before starting a new request. An expired token follows the published out-of-horizon policy. Aborted slots stay retired. Late bytes from the old owner can enter cleanup only after the fencing and retention checks below.

**First storage configuration to qualify.** P0 freezes one proposed AWS-region configuration using S3 Standard, a multi-AZ PostgreSQL catalog and the locked Rust dependency set; P0S qualifies it against the other candidates. Record the exact region, API/endpoint, versions, writer durability mode, encryption, delete policy and independently exercised failure domains. Verify conditional create and manifest update preconditions under contention, complete multipart writes, read/list visibility and recovery after node loss. Test AZ loss before advertising AZ-loss tolerance. Other providers and a region-wide failover promise each require a separate result. A buffered write cannot satisfy a receipt. WAL-only mode may qualify for admission with sealed reads. The active-indexed read profile requires a writer mode that supplies the necessary MemTables and maintained indexes. [S3 conditional writes](https://docs.aws.amazon.com/AmazonS3/latest/userguide/conditional-writes.html) · [Lance MemWAL](https://lance.org/format/table/mem_wal/)

**Physical fence and GC ownership.** The P0S MemWAL trial uses retained WAL collision evidence. The Rust maintenance coordinator must preserve collision positions reachable by any earlier writer that could resume, including its pending appends/flushes. If those positions cannot be bounded, retain the whole affected retired incarnation until old writers have demonstrably lost physical write access and previously issued writes have settled. A lease expiry or a catalog epoch change alone does not prove this. Before production, demonstrate safe, bounded collection in the selected deployment or use the object-plus-catalog segment journal. An alternative epoch-partitioned or post-write recheck protocol needs an independent test on the pinned build covering append, flush, compaction and replay. [Lance GC fencing warning](https://lance.org/format/table/mem_wal/#garbage-collector)

In PostgreSQL the coordinator records a deletion permit for exact object versions/generations, shard incarnation, catalog epoch and verified replacement coverage. In one serializable pin/retirement protocol, check consumer and recovery floors, in-flight work, current/retained release roots, legal holds, export/reader pins, index catch-up and physical fence evidence. Mark eligible objects as retiring, preventing subsequent pins of those versions, before issuing conditional deletion. On restart reconcile the permit and object state idempotently. Disable bucket lifecycle rules that bypass this protocol. SSTable removal also requires verified base coverage without duplicate or missing generations and a sound index path for every retained read cut.

**Mandatory G0/G1 failure sequence.** Pause writer A before its next append. Let B acquire a higher epoch and append. Archive eligible data and exercise real WAL GC, including attempted deletion of the collision position. Resume A and try both append and flush. A third process queries and replays. Inspect physical keys, manifest reachability, registration and recovered digests. The old owner cannot publish, displace a valid row or corrupt replay. If the mechanism retains the collision position, assert its deletion was denied while other eligible objects were collected. Exercise eventual safe reclamation too. Sealed public reads alone cannot pass this journal test.

**G3 schema transition.** Drain or seal the affected shards before changing a physical schema, primary key, nullability, sharding field or maintained index unless the exact old/new writer and reader combination has passed its online transition fixture. Stable field-ID renames and compatible widenings can be admitted individually. Tightening nullability or narrowing a type requires validation of retained values and an explicit old-to-new mapping. Retain old schemas, cursors and indexes required by live pins. Replay old WAL with active and frozen MemTables present, evolve the writer, build or remap the index, transfer ownership, and verify a fresh reader and an old pinned page against the sealed oracle.

#### Upstream improvements and ownership

These are integration hypotheses. Start by exercising existing APIs on a mutually compatible pinned crate set. Upstream changes are justified by a failing conformance test or a measured cost. Tracing-specific logic belongs in our Rust services.

| Priority | Existing hook → capability to qualify or extend | Owner, acceptance and fallback |
|---|---|---|
| P0S · durable progress and replay | `ShardWriter`, fenced WAL append and `WalTailer` exist. Qualify durable per-request range resolution across group commit, stable idempotency lookup after a lost reply, consumer retention pins and safe handoff to sealed rows. Qualify the coordinator’s deletion permit, retained physical fence and third-process replay. Implement any required reusable receipt or physical-fence hook in Lance and qualify the resulting commit under Part II §4.3. | Storage. Replay all acknowledged rows after GC, old-writer return and owner replacement. Framework receipt ledger and sealed-range directory first; use the journal fallback on failure. |
| P0S · snapshot reads across tiers | `ShardSnapshot` and `LsmScanner` exist. Qualify addressable, repeatable base + shard cuts with policy-safe per-tier candidate masks, deterministic pagination and scan/FTS parity across freeze + compaction. Consider upstream pin/export/import of snapshot descriptors and GC leases. | Query/storage. A new reader on another node reproduces the old visible set after two compactions. Seal the cut for committed queries until proven. |
| P0S · path-aware search and completeness | Single-path JSON wrappers and document FTS exist. Probe escaped/repeated paths, raw literals, value boundaries and analyzer limits. Where needed, add a reusable path/leaf tokenizer and position/validity-aware search plugin with coverage by field, segment and revision. | Index/query. Zero missing authorized exact matches against a strict scan on capped/ambiguous values. Ship an exact residual scan for missing native coverage. Qualify a Lance index extension when the native baseline misses its documented semantic or cost target. |
| P1 · selection, limit and cost | Existing scans, pruning, cache and DataFusion hooks can serve many requests. Measure scatter/gather for random IDs, ordered top-K across shards, fetch-after-limit, postings I/O and hot-owner changes. Consider reusable bounded sorted streams, row-selection pushdown and per-tier plan metrics. | Query. No false early stop and no body reads for metadata-only pages. Lance owns the physical trace and thread directories. DataFusion operators use Lance scans and bounds to implement the trace query semantics. |
| P1 · live-to-sealed indexes and maintenance | Record maintained indexes and generations. Test native remap, mixed indexed/unindexed fragments, writer failover, tombstones and shadow analyzer catch-up. Expose coverage, rewrite bytes, queue age and GC pin debt if the integration cannot observe them. | Lance remaps or rebuilds the index with its table version. Agent Trace publishes that version with the other release inputs. Reserve maintenance capacity and prove backlog decreases under sustained live load. |
| P1 · OSS service operations | The lower-level writer already provides fencing and backpressure metrics. Build shard ownership/discovery, routing to hot MemTables, remote read RPC, recovery, fair admission, compaction/GC scheduler and upgrades around those APIs. | Framework infrastructure or Enterprise operator. Reassignment under load must preserve every acknowledged receipt and existing pinned page. No Lance format fork required. |
| Product layer | OTLP, source-specific identity/revision folding, tree/thread and causal queries, field authorization, alerts/rules, erasure inventory, reproducible learning exports and UI. | Framework. Keep these contracts above storage so index changes, Enterprise adoption or an alternate journal cannot change answers. |

### 2. Index-by-index audit and physical ownership

#### Lance index requirements

Across the [query scenarios Q01–Q16](#query-acceptance-scenarios), Agent Trace requires the following access paths from Lance. Lance owns every physical index over trace data. Agent Trace defines the logical relations, enforces policy and publishes releases. The journal and catalog use their own keys for receipt and metadata transactions.

| Required Lance access path | Keys or indexed values |
|---|---|
| Exact identity, ordered lookup and traversal (I01–I04) | Scoped event identity and revision, run/trace ID, the complete newest-first sort key, forward and reverse trace edges, and thread membership in turn order. |
| Fragment pruning (I05) | Versioned range and null statistics. A fragment with unknown bounds remains eligible. |
| Typed JSON, path existence and text search (I08–I10) | Typed path values or indexed promoted columns with validity, a path dictionary with presence postings, and inverted term postings with positions scoped to a field and a single leaf. |
| Keyed access to derived relations (I13–I16) | Look up feedback by subject, key and revision, and summaries by group and window. The same exact and ordered lookups serve payload locators, dependencies, and membership in experiments and exports. |

Three MVP scenarios also require named physical structures for qualification. **E22** exercises Cuckoo filters on active identities and Ribbon filters on sealed segments. **E25** exercises the `TRJSIDX1` Lance JSON/text index layout. **E27** exercises the Lance `IVF_HNSW_SQ` vector index on failure embeddings against exact search. Their production use depends on the measured workload. [Stage M blueprint requirements](Agent_Trajectory_MVP_Implementation_Plan_v0.5.md#stage-m--engineering-blueprint-implementation)

Bitmap, label-list, B-tree, n-gram/FM, Bloom and explicit zone-map indexes are workload-dependent choices. For each selected index, Lance must expose its coverage at the requested table version, account for updates and deletions, and preserve pinned reads through compaction or rebuild. An exact query must check uncovered eligible rows or report that it cannot deliver the exact result. [Per-index qualification decisions](#index-qualification-decisions)

An index type listed in the Lance format is a candidate until the exact Rust binding, table mode, predicate pushdown and compatible dependency versions pass CI. **Required** denotes a framework access or result contract. **Selective** denotes a structure deployed where data and workload justify it. **Deferred/internal** denotes an upstream capability outside the baseline. A default trace deployment needs no embedding model or Bloom filter. [Lance index format inventory](https://lance.org/format/index/) · [Scalar operators](https://lance.org/guide/scalar_indexing/) · [Index lifecycle](https://lance.org/guide/indexing/)

| ID / disposition | Structure and key | Query benefit | Validation, failure or fallback |
|---|---|---|---|
| I01 required | Scoped receipt token and sequence, sealed receipt ranges, exact identity/revision directory; primary-key sidecars where available | Idempotency, replay and conflict reads | Byte-compare complete scoped key on digest collision. Exercise reactivation, erasure and horizon expiry. A probabilistic positive cannot drop an event. E22 requires a Cuckoo/Ribbon comparison for the MVP. Deployment is selective. A negative can skip a probe only with trustworthy generation coverage and a conditional exact insert. |
| I02 required | Exact run/trace directory by scoped native ID → partition/time chunks + release; sorted ranges within chunks | Q01–Q04 including random IDs and giant traces | A UUIDv7 time hint is optional. Probe cost bounded as unrelated history grows 10×; cold lookup does not enumerate historical days. An optional shard-owner cache must resolve the requested revision or fall back to the pinned authoritative source. |
| I03 required | Ordered project/time/run and project/time/root projections; optionally per-sort projections | Q01–Q03/Q12 newest, oldest, stable pagination | Unique order key, conservative bound per segment plus coverage for revisions that can change sort/filter. Unproven orders use bounded selection or asynchronous scan. For newest-start order use bounded UTC strata and a full-tuple tie-break under IV §3. |
| I04 required | Trace-to-members, forward/reverse typed adjacency, trace root, thread→ordered turns, run→thread, chunked replay | Q02/Q04/Q08. Cross-trace links are separately typed and scoped. | Traversal bounds, cycle and orphan states; many-to-many membership has explicit policy. Filter limits applied after witness resolution. |
| I05 required | Release manifests, fragment/segment min/max, null statistics, row counts, cohort/time/hash routing; optional Lance `ZONEMAP` and zone write seeds | Segment pruning and bounds | Unknowns keep segment eligible. Measure on physically sorted and shuffled data; seeds describe writer statistics and are not a separate user query. |
| I06 selective | Lance `BITMAP` on low-cardinality status/type; `LABEL_LIST` for list tags | Equality, sets and membership including any/all tags | Differential for empty arrays and nulls; detect index expansion on near-unique tags. |
| I07 selective | Lance `BTREE` on IDs/time/latency/typed promotions and constrained numeric values | Equality, IN, range, applicable null checks | Ensure units, decimal scale, null semantics and field ID match. A single-column B-tree need not satisfy a compound SQL order. |
| I08 required capability | Lance `JSON` path wrapper with typed target index, or governed promoted scalar plus extraction-validity column | Strict equality/range on selected paths and exact JSON functions | Coercing conversions require a safe superset and residual evaluation, or bypass the index. One configured path does not index arbitrary keys. |
| I09 required capability | Path dictionary and presence postings, with escaped components, prefix enumeration, container/null entries and leaf identity | Q05 arbitrary path/prefix, Q06 same path/element | Build from the authorized representation. Unindexed paths and elements scan with identical traversal. Indexing every arbitrary path as its own column is unnecessary. |
| I10 required capability | Lance `INVERTED` as baseline for authorized text/JSON. Lance index extension with a per-segment path dictionary, term→path postings and optional positions | Q06/Q07 fielded/unfielded token and phrase; optional relevance ordering | Evaluate match, phrase and Boolean operators independently. Phrase positions must stay within a single value. Rank requires global authorized statistics or a versioned, documented score. MVP v0.5 requires the aligned sidecar implementation and matched measurements under E25. |
| I11 selective | Lance `NGRAM` candidates and exact recheck; alternatively `FM` for exact substring on a supported string representation | Infix, short literals, constrained wildcard acceleration | Compare Unicode, case and pattern length to reference. Absent a mandatory literal anchor or valid superset, scan. Negative queries complement only exact matches in a known authorized universe. |
| I12 selective/off by default | Lance `BLOOMFILTER` and supplementary skipping structures | Exclude certainly absent keys for sparse probes | Measure false-positive extra GETs and CPU versus I02/I07. Exact reads verify survivors. Disable when net I/O cost rises. A per-segment token-shingle filter for phrase pruning is a candidate experiment under the same rule; Braintrust reports large segment elimination from trigram shingles, which is vendor evidence and not a result for this corpus. |
| I13 required | Feedback index by subject/key/feedback ID/revision; secondary by key, typed score/value; scoped label membership | Q03/Q08–Q11/Q15 correlated filters, score sorting | Bind properties to one feedback instance. Retract a late correction atomically. Re-evaluate fields affected by a change in policy. |
| I14 required | Trace/thread/user summaries, per-bucket counts and usage, contribution membership, optional mergeable sketches | Q02/Q08/Q09/Q12/Q13 | A materialized answer carries grain, policy, currency, grouping semantics and cut. Exact recomputation for incompatible queries. Never merge percentiles by averaging bucket P99s. The signed-delta and sketch-replacement rules in II §6 govern corrections. |
| I15 required | Payload locator/authorization, subject→dependent references, deletion overlays and projection eligibility | Body fetch, erasure, safe joins and sharing | A negative search, facet or cached count cannot reveal suppressed data. Rebuild after mixed hold/erase. Opt-in previews share the same revision, authorization and erasure scope. |
| I16 required | Example→experiment→run, export membership; stream repair-dependency, source frontiers, pin/outbox and release-root indexes | Q03/Q10/Q15, correction/reproducibility | Multiple experiment repetitions preserved. Exact membership + pin tests across compaction, revocation and restore. |
| I17 optional | Exact vector scan; Lance `IVF_FLAT`, `IVF_PQ`, `IVF_SQ`, `IVF_RQ`, `IVF_HNSW_FLAT`, `IVF_HNSW_SQ`, `IVF_HNSW_PQ` candidates | Similar-trajectory retrieval; optional hybrid ranking | Record model/dimension/metric, probes, candidate count, refine, filter order, recall@K/latency and indexed-tail coverage. IVF_FLAT returns exact distances within probed partitions; subsetting partitions still makes global search approximate. Failure grouping may use approximate neighbors with a separately versioned assignment algorithm. |
| I18 deferred | Lance experimental `LISTELEMENT` for constrained list-of-struct predicates; `RTREE` for spatial predicates; experimental MinHash LSH for set similarity | Same-element filters, spatial workloads, approximate sets respectively | Only list-element semantics intersect baseline needs; provide an exact element-scoped residual. Spatial and similarity indexes can be enabled with a consumer and a benchmark. |
| I19 internal | Lance fragment-reuse index, MemWAL system index, per-SSTable primary-key structures and native row/deletion mapping | Compaction row remap, hot-generation discovery and visibility | Keep logical IDs stable; enforce newest valid row/tombstone before output. Never expose a fragment row address as a durable public ID. |

#### Index qualification decisions

The inventory fixes the lookup contract and which component owns it. The table below specifies the candidate access path and its correctness check for each ID. The journal and catalog enforce transactional metadata decisions. Every physical index over trace data, including an extension needed for a missing access path, belongs to Lance.

| Entry | Physical path to qualify | Reference result and lifecycle check |
|---|---|---|
| `I01` | Exact scoped token lookup in the journal's receipt authority. Probe exact identity and revision keys in Lance for normalized facts. | Retry one token with identical bytes after takeover and recover the original receipt. Different bytes conflict. Replaying one logical revision through two receipts yields two receipt records and one winning fact. Repeat after a filter rebuild. |
| `I02` | Lance exact lookup by full scoped run or trace identity. | Resolve Q01 and Q02 after fragment rewrite from both pinned versions. Check identity against a full key comparison and the read budget as unrelated history grows. |
| `I03` | Lance ordered access to current run/root headers using the complete Q03 sort tuple. | Reopen Q03's rank-20 cursor across compaction and correction. Match the exhaustive sort. Unknown segment bounds require visiting the remaining eligible rows. |
| `I04` | Lance key and range lookups on typed membership and edge relations, in both traversal directions. | Q02, Q04 and Q08 match traversal of the authorized edge rows. A membership change appears only at the new release. |
| `I05` | Lance manifest and fragment statistics for range and null pruning. Qualify a zone map where useful. | For Q03, remove the bounds on the fragment containing the twentieth winner. It stays eligible and the result matches the full scan. Recheck statistics after rewrite. |
| `I06` | Selective bitmap for status/type and label-list for tags. | Q03 and Q13 match scalar and list evaluation with nulls, multiple tags and a corrected status. Cover newly written fragments by scan until indexed. |
| `I07` | Selective B-tree for equality, membership and ranges on typed IDs, times and promoted scalars. | Q01 and Q06 match typed comparisons at both ends of a range. Recheck coverage after updating a promoted field or its type. |
| `I08` | Lance typed JSON-path index or a governed promoted value with an extraction-validity column. | Q06 distinguishes numeric 10, string “10” and null. Route incompatible extraction versions or validity states to the strict decoder. |
| `I09` | Lance path dictionary with presence and leaf postings. | Q05 distinguishes a literal dot, nested components, null and absence. Rebuild after a path encoding change and scan uncovered paths. |
| `I10` | Lance inverted text index with positions. Qualify a Lance path/leaf extension where required for phrase semantics. | Q06 and Q07 require positions within the same leaf. Compare indexed plus residual matches to the authorized decoder across analyzer changes and uncovered fragments. |
| `I11` | Selective Lance n-gram candidates with literal verification, or an FM index on a qualified string encoding. | Q07 substring results match a complete literal scan. An unsupported pattern or encoding takes the scan path. Repeat after compaction. |
| `I12` | Selective Bloom filter, disabled by default. Use a negative only on the generation it fully covers. | A false positive triggers an exact probe. A stale filter cannot hide a newly inserted Q01 key. Compare probes and bytes against the filter-disabled plan. |
| `I13` | Lance lookups by feedback subject, key, ID and revision, with typed score/value access. | Q10's correction changes the winning score and order at R2. A historical read recovers R1 and a grant change suppresses revoked feedback at either cut. |
| `I14` | Versioned Lance summary and contribution tables keyed by grain, group and time bucket. | Q08, Q09 and Q12 match independent aggregation of eligible rows. Recompute a summary when the requested grain, policy or input cut differs. |
| `I15` | Governed payload locators and dependency lookups in Lance, checked against current suppression and policy state. | Q01 metadata reads fetch zero body bytes. After Q11 revocation, pinned pages and cached locators yield no protected bytes. |
| `I16` | Lance membership lookups for examples, experiments, exports and repair dependencies. The catalog records the release, pin and outbox decisions. | Q10's ordered cells and Q16's export membership survive compaction. Q15 redelivery resolves to the original logical action. |
| `I17` | Optional Lance vector search. Compare the selected IVF or HNSW configuration to exact vector distances on the same authorized population. | For Q14 or enabled failure grouping, record recall at K, model version, unindexed tail and deletion handling across rebuild. Apply the preregistered recall target to approximate results. |
| `I18` | Deferred list-element, spatial and set-similarity accelerators. Use an exact element-scoped scan for the required same-element predicate. | Q06 must still distinguish matches on different elements with these accelerators disabled. A separately enabled type needs its own workload and reference result. |
| `I19` | Lance-internal fragment, deletion and row-address mappings, plus MemWAL system indexes where that profile is enabled. | Repeat Q01 and Q03 against old and new versions after a row remap. A public ID or cursor must continue to identify the same logical row at its pinned release. |

The G0 qualification matrix records a result per ID (I01–I19), candidate and applicable storage tier (hot, SSTable, sealed). Record the backend, pinned crate revision and features, policy scope, supported predicates, exact/candidate/approximate semantics, coverage, build/drop/rebuild/remap behavior, and the executed plan or measurement for each qualified path. Mark a disabled, deferred or unverified path explicitly and identify its reference path. Use the [query acceptance scenarios](#query-acceptance-scenarios) to check exact answers. An indexed latency or I/O claim also needs a measured qualifying plan on the specified workload. [JSON wrapper and supported expressions](https://lance.org/format/index/scalar/json/) · [Lance JSON](https://lance.org/guide/json/) · [Full-text search](https://lance.org/guide/full_text_search/) · [Vector choices](https://lance.org/guide/vector_search/) · [System indexes](https://lance.org/format/index/) · [Zone write seeds](https://lance.org/format/index/scalar/zone_write_seeds/)

**Verified Rust builder surface.** The documented LanceDB v0.41.0 `Index` enum exposes 17 choices. One is `Auto`; the concrete scalar/text builders are `BTree`, `Bitmap`, `LabelList`, `Fm`, `ZoneMap`, `NGram`, `BloomFilter`, `RTree` and `FTS`. The remaining seven are the IVF variants in I17. JSON wrappers, list-element/MinHash experiments, write seeds and system structures appear at other Lance layers. They require a lower-level integration or native maintenance path; none can be inferred by setting an arbitrary enum string. The OSS MemWAL module exposes a plugin registry and live indexes. Measure each exact hot/sealed combination, especially FTS positions and recent unindexed rows, in the chosen binary. [Rust Index enum](https://docs.rs/lancedb/latest/lancedb/index/enum.Index.html) · [MemWAL index registry](https://docs.rs/lance/latest/lance/dataset/mem_wal/index.html)

##### Conditional JSON posting layouts

The E25 sidecar is a proposed physical layout within Lance. Lance builds, reads and versions it through the dataset index API. Compare it with existing Lance JSON/scalar/text indexes and an exact reference scan for Q05–Q07. A candidate segment stores a versioned path/term dictionary (an FST is one option), presence and term postings (e.g. Roaring bitmaps), leaf identities and within-leaf positions, validity bitmaps, overflow offsets, checksums and coverage for its row-address domain. Bind analyzer, source cut, revision and authorization projection. Scan uncovered or truncated leaves and verify ambiguous candidates. A negative predicate complements the completed exact result within the authorized universe. Range coalescing weighs request overhead against extra bytes, including gaps. S3 supports one contiguous range per GET. Compare multiple requests with a widened range under the actual grant. Treat 64 KiB alignment as a benchmark parameter. Add LangChain's published SmithDB settings as a second parameter set: reads coalesced across gaps of up to 1 MB into windows capped at 16 MB, a 32 MB postings budget per row group and 128-document bit-packed posting blocks. [S3 GetObject range semantics](https://docs.aws.amazon.com/AmazonS3/latest/API/API_GetObject.html)

**MVP implementation and acceptance · E9.** Implement exact literal search over decoded JSON values at a selected field/path and pinned release. A raw-byte prefilter may skip decoding only when the stored representation and predicate guarantee that a byte miss excludes a semantic match. Otherwise run the decoded residual evaluator. Verify the path, leaf and validity before emitting a hit. For the literal `error` at `output`, `{"output":"err\u006fr"}` must match and `{"metadata":"error","output":"ok"}` must miss. Include an unauthorized matching field and an uncovered or capped index entry. Require the exact authorized, ordered IDs from an independent decoded scan through the public query path.

**Acceptance · Indexing, G3.** Compare against an authorized, leaf-aware full scan and the native-index plan. Include a phrase split across different array elements, negative predicates, capped/deep values, revocation, distant postings and incomplete coverage. Require identical exact results. Report GET count, transferred bytes, build space and tail latency.


##### Optional negative filters for identity lookups

The receipt authority serializes the admission decision using the scoped token and digest. Lance owns the exact directory and any negative filters over trace identities in its datasets. Only the durable admission decision reserves the token and establishes a receipt. MVP v0.5 requires the G1/G5 Cuckoo and Ribbon implementation and its comparison with the exact path under E22. A trustworthy negative may bypass only an exact lookup for the generation it fully covers. An uncertain, stale, absent, full or failed filter takes the exact path. Concurrent first inserts must still serialize on the exact scoped identity. Retain revision, reactivation and erasure handling. Measure distinct keys, segment overlap, cold probes avoided and added CPU, RAM, rebuild and recovery cost. Size from the target per-query fan-out and observed distinct-key rate. A 0.1% per-filter false-positive target requires at least 9.966 bits per distinct key before overhead. Deployment requires an economic win against the exact directory alone. [Ribbon filter space bound](https://arxiv.org/abs/2103.02515)

**Acceptance · Storage, G1/G5.** Replay realistic new-key, duplicate and revision mixtures against the exact directory alone and with each filter enabled. Force insertion failure, rebuild, concurrent duplicates, movement and erasure. Require identical outcomes and fewer charged disk/object probes at an agreed total memory, build and recovery budget.


### 3. SmithDB engineering challenges and our execution plan

| Challenge observed in SmithDB | Rust implementation choice | Test that changes the decision |
|---|---|---|
| Progressive newest-K over overlapping segments | Keep scoped, sorted run/trace headers with conservative tuple bounds. Visit high-bound segments first. Merge globally by sort key and stable entity ID. Resolve revisions, authorization and all witnesses before counting a winner. | An older segment contains a recent correction or a higher-ranked tied row. Early stop is valid only when every unseen bound is strictly below the Kth eligible tuple and no unseen revision can invalidate a winner. Otherwise continue or read current materialized headers. |
| A new event has reached a writer but cold storage reads are expensive | For LIVE_MEMWAL, route a registered hot range to the current shard owner with the pinned receipt cut. CORE waits for a sealed release that covers the range. Bind owner RPC to fencing epoch and immutable range/digest. On cache miss, node loss or stale owner, recover sealed/WAL coverage or return a freshness error. | Kill the writer between ACK and a read from a new client. Force hot-node affinity off and measure both latency and exact completeness. |
| Agent runs arrive in pieces over hours and may be corrected | Append facts and project current state with the Part II reducer. Push event predicates down only when they preserve the merged-row truth, or gather a proven candidate superset and refold all relevant facts. | A tag in the start, latency in the terminal update and revised feedback days later must qualify together. Remove a formerly matching status and check a negative query. |
| Many small files and repeated updates inflate request count and write amplification | Bound flush by age/bytes; compact recent deltas conservatively and stable cold groups more aggressively. Separate compaction from admission; choose jobs by fanout debt, delete age, read heat and pin budget. | Sustain the load for 24 h, inject maintenance outage, measure service rate, recovery slope, old-snapshot correctness and bytes rewritten per byte admitted. |
| Deletes, TTL and changed retention apply to immutable files | Maintain a current suppression epoch and delayed rewrite. A hold or retention upgrade affects just its authorized membership. Recompute affected summaries, sidecars, caches, subscription/export eligibility and search ranks. | Delete while two generations, an old cursor, an export and a restored backup exist. Time to logical suppression and eventual purge reported separately. |
| Large nested payloads dominate traffic | Store projected headers, searchable authorized leaves, previews and separately governed blob references. Fetch permitted full bytes only for survivors that require output or exact verification. | Metadata-only pages read zero full-body bytes. Exact residual queries report payload verification bytes. Test 1 MiB and 16 MiB payloads with a low-selectivity filter. |
| JSON, phrases and highly skewed postings make per-object seeks costly | Try native indexes first. For a missed requirement, qualify a Lance index extension with sorted path and (term,path) dictionaries, bounded postings blocks, row-group term bounds and separate positions. Schedule coalesced ranges and defer positional decode until candidate intersection. | Common/rare tokens, unanchored negatives, arbitrary paths, one giant document, multiple languages and incomplete fragments. Track GETs, transferred bytes, peak builder memory and scan equality. |
| Cache locality competes with balancing hot tenants | Start with virtual-shard rendezvous routing, bounded read replicas and admission by tenant/workload. Record the routing epoch; move hot slices on queue/byte pressure. Object generations/digests keep cached content verifiable. | Rebalance a noisy tenant during writes and pinned pagination. Compare cold/warm and per-tenant P99. Losing a cache affects latency only. |
| Cold scans, rules, mutations and stats compete for memory; UUIDv4 and open time ranges cause fanout | Reserve pools for interactive, maintenance/mutations, stats/rules and export. Size pools from queue age, scan bytes, memory and spill, alongside CPU. Exact ID directories work without embedded timestamps. Offer asynchronous jobs for broad scans. | Run a multi-day scan and a rule retry storm while small tenants read old random IDs and delete subjects. Publish P99, rejection codes, memory ceilings and oldest pending mutation. |

LangChain confirms that SmithDB uses Rust, DataFusion and the Vortex file toolkit, including custom layouts for its inverted index. The proposed framework uses Lance for canonical serving and evaluates Vortex first for immutable exports (Part II §7.1). [SmithDB index design](https://www.langchain.com/blog/full-text-search-in-smithdb-designing-an-inverted-index-for-object-storage)

LangChain's initial architecture report describes object-backed LSM segments, a PostgreSQL metastore, compaction and cache-oriented routing. Later posts describe the index layout and per-segment fallback. Self-host guidance adds operational symptoms under sustained overload. These are observed workload constraints; the implementation choices in the middle column are proposals for this framework. [Architecture and challenges](https://www.langchain.com/blog/introducing-smithdb) · [Search construction and execution](https://www.langchain.com/blog/full-text-search-in-smithdb-constructing-and-querying-our-inverted-index-pt-2) · [Self-host operational issues](https://docs.langchain.com/langsmith/self-host-smithdb-common-issues)

#### Query contract and physical plans

For Flight SQL, Part II §7.2 defines the client grammar and capability restrictions. All query entry points lower to a typed request carrying `entity`, authorized projects, effective time bounds, scoped predicates, selection, total ordering, page size, cut, consistency mode and verification budget. A deployment publishes its supported field/operator/scope triples. A caller can request `committed(as_of)`, `at_least(receipt_vector)` or labeled preliminary reads. The two committed modes use catalog releases in CORE. Under LIVE_MEMWAL every participating scan, remote split and index must enforce the Part IV §1 cut before revision folding, truncation or counting, or switch to an equivalent sealed input. Opaque signed cursors bind the query digest, policy fingerprint, snapshot, last total-order key and expiration. If authorization changes, invalidate the cursor and require a fresh authorized query.

```json
{
  "entity": "threads",
  "projects": ["support"],
  "time": {"start": "2026-11-01T00:00:00Z", "end_exclusive": "2026-11-02T00:00:00Z"},
  "consistency": {"mode": "committed", "release": "R42"},
  "where": {
    "and": [
      {"scope": "thread", "gt": ["turn_count", 5]},
      {"scope": "any_run", "and": [
        {"eq": ["run_type", "tool"]},
        {"phrase": {"field": "output", "path": ["result", "message"], "text": "quota exceeded"}}
      ]}
    ]
  },
  "select": ["thread_id", "turn_count", "matching_run_ids"],
  "order": [["last_turn_start", "desc"], ["thread_id", "asc"]],
  "page_size": 20
}
```

For this request, pin R42 and the authorized project, get thread membership and counts for the stated turn-start window, intersect tool-run IDs with same-leaf phrase candidates on authorized turn traces, then semi-join qualifying thread IDs, order and limit. This profile defines the any-run witness universe as visible runs of those turns, including long-running child spans crossing the time boundary. An explicit run-event-time constraint further restricts that universe. Resolve visible revisions before matching. A trace with “quota” in one leaf and “exceeded” in another does not qualify; a qualifying sibling does. Return matching authorized witness IDs and only then hydrate requested previews.

| Proposed physical node / data model | Implementation detail | Invariant |
|---|---|---|
| `VisibleRunScan` · snapshot-scoped `run_state`, `run_revision` | Read the sealed release or apply the live receipt selection before folding revisions. Read the visible-key directory, typed before/after changes and current suppressions. Projection pushdown includes columns needed only by predicates. | A mutable predicate against raw start/end facts may be pushed below the fold only with a proof of equivalence. |
| `ScopedExists` · root/member/turn edges | Dot/path escaping is compiled once. Intersect entity candidates and existential witnesses by scoped trace/thread key. Spill partitions and semijoin rather than multiplying output rows. | Distinct witnesses allowed only where the AST explicitly binds them separately. No use of a forbidden root or member as a witness. |
| `SegmentSearch` · Lance scan | Request candidates and coverage from Lance for the pinned dataset, field/path, analyzer, locale and permission projection. Lance binds the index checksum and generation to the fragment and row-address domain and reports uncovered fragments or truncated content. | For authorized visible rows V and soundly covered subset C, exact answer is the verified indexed matches in C union a reference scan over V minus C. Use an authorized superset or exact scan when C cannot be determined. Apply complement only after that union. |
| `LeafSearch` · document and leaf projections | Identify each leaf by scoped run revision, field, an escaped path, array element/ordinal and leaf ID. Token positions reset at leaf boundaries. Keep validity and coverage for containers and nulls. Lance interns keys and merges postings in bounded runs. | Same-element and same-leaf phrases cannot match across list elements or keys. A capped analyzer routes uncovered content to verification. Body permissions precede snippets, scoring and facet counts. |
| `TraceTopK` and `LateFetch` | Evaluate bounds on **current visible headers**, merge ordered pages, and late-fetch selected body ranges. Budget time, candidate blocks, physical bytes and peak memory. | Exact requests return complete results or a typed error/resumable job. Returning an undocumented truncated result is a release blocker. |
| `MetricsScan` · run contributions and rollups | Model `(subject, observation, attempt, metric, revision, value, unit, currency, source)`. Deduplicate metering events; tag provider totals as inclusive or leaf charges. Rebuild when coverage, policy or attribution changes. | A parent already reporting child costs cannot be added twice. Unknown amounts remain unknown; publish coverage. Counts and rates name grain, filter, timezone, denominator and zero-population behavior. |

**Registration, evolution and observability.** Lance builds a shadow index for pinned input, catches up later changes and records coverage in its table metadata. Agent Trace checks the reference predicate and publishes the verified table version through the release catalog. Keep old cut-compatible generations while pinned. Rebuild after a row remap or publish an audited exact remap. Distinguish authorized corpus size, restricted content, searchable bytes, analyzer exclusions, failed verification, residual bytes, candidate/witness counts and approximate recall. Access-sensitive counters, dictionaries, term frequencies and timing diagnostics are restricted to the appropriate policy scope. `EXPLAIN ANALYZE` should identify each store request class, bytes fetched for projections versus verification, tier, fallback reason and cut.

##### Newest-first execution for run search

CORE status search and newest-first Q03 share the order `(start_time DESC NULLS LAST, run_id ASC, tenant_id ASC, project_id ASC, source_ns ASC, trace_id ASC)` over scoped runs. Compare the UTC timestamp at its stored precision and the non-null identity components by canonical byte order. This tuple ends in the complete stable identity of the run. Version the comparator and use that same tuple in segment bounds, local and cross-domain merges, cursor encoding and strict resume-after comparisons. Visit UTC start-time strata newest first, intersect the authorized predicate, resolve current eligible revisions at the pinned cut, and fill a bounded heap of K winners. Every unopened segment, live tail or late-correction overlay must supply a conservative upper bound on the entire final sort key. Stop only after K eligible winners exist and every remaining bound cannot beat the Kth winner. Unknown or stale bounds keep the range eligible. A time-only tie must be explored when IDs can change the outcome. Q08 last-turn order, Q12 user activity and cost/latency sorts use an equivalent bound for their actual key or continue to a complete merge. The opaque page cursor binds the original cut, last sort tuple and comparison version. For authorized multi-project Q03 under `ReceiptCutSet/v1`, apply those bounds independently within each domain and merge the eligible streams by the same total order. A domain without a proven remaining upper bound stays eligible; the coordinator cannot stop globally until every participating domain is exhausted or cannot beat the Kth winner. The opaque cursor binds the cut-set and statement digests as well as every participating policy fingerprint.

**MVP acceptance · E10.** Create a run in each of two authorized projects with the same start time, external run ID, source namespace and trace ID. Pin both project releases and paginate with page size one. Compare the concatenated scoped identities with an exhaustive sort over the same cut set. Require both rows exactly once in the same order after a newer release or compaction. Exclude a third, unauthorized project carrying the same IDs.

**Acceptance · Query, G3.** Compare the exact ordered IDs and page two with an exhaustive sort. Include ties, a rare filter, a deleted winner, a cross-segment correction and a highest-ranked inaccessible row. For an unsupported sort, assert the plan takes the complete path. Measure segments skipped, bytes and p95 first-page latency.


## Part V — Implementation and qualification

### 1. Delivery plan

The sequence below is a planning estimate for two pairs of Rust storage/query engineers, one product/observability engineer and shared SRE/QA support. P0 is the two-week mandatory baseline; P0S receives a separate estimate for topology selection and proposed spikes. P0S depends on the P0 baseline, so it cannot also finish in week 2. From v0.12 the week numbers for P1–P5 are counted from the **P0S exit** and written S+n; P1 must not start before CORE topology selection. Weeks are illustrative. Name a stream-processing lead from the engineering team and reserve independent QA time for the batch oracle. Staff the overlapping work before adopting these dates. PB infrastructure, licensed baseline access and externally observed availability can extend qualification. Phase exits are deliverables; the 1 PB run and comparative claim have separate approval criteria.

**MVP delivery.** The prototype built the segment journal before applying the Stage D MemWAL selection criteria. MVP v0.5 retains that baseline and adds the Stage M blueprints. Stage N exercises the baseline, E9–E14 and E16–E29, with smoke before scored benchmarks. Its passing report identifies the artifacts for the separate Stage O production trial under E15. [MVP plan v0.5](Agent_Trajectory_MVP_Implementation_Plan_v0.5.md#execution-order-and-stage-dependencies)

##### Delivery baseline relative to P0S exit

v0.11 gave P0S a dependency on the completed P0 baseline and, in the same table, assumed that P0S ended with P0 at the end of week 2. Those statements leave P0S no duration. The plan now has three segments.

| Segment | Timing | Rule |
|---|---|---|
| P0 | Kickoff weeks 1–2 | Mandatory baseline. Environment provisioning and candidate-artifact access for P0S may be prepared in parallel; scored P0S trials need the locked baseline. |
| P0S | A time-boxed window after the P0 exit, sized at the P0 exit review. Three to five weeks is a candidate allowance for the journal, fencing and scan trials named in the table. | Optional spikes are estimated separately and do not extend the window. A missed window triggers the fallback selection in Part IV §1 instead of an open-ended trial. |
| P1–P5 | Weeks S+1 to S+14, where S is the P0S exit week | Fourteen weeks of overlapping work with the named staff. |

Kickoff-relative elapsed time through P5 is two weeks, plus the P0S window, plus fourteen weeks: nineteen to twenty-one weeks at the candidate allowance. Any external statement of a date quotes all three terms.

| Phase / indicative weeks | Depends on | Work package and accountable role | Exit, kill criterion and next step |
|---|---|---|---|
| P0 · weeks 1–2 · mandatory build and contract baseline (G0 baseline) | Input capture profiles and sample traffic | Storage/query leads with Rust platform and QA. Freeze Cargo.lock, flags, license BOM, provider/Flight SQL build and the proposed object-store configuration. Deliver the locked conformance package plus two-shard and multi-domain wire fixtures first. Publish the public dialect/capability catalogue, measurement and meter definitions, reference join/operator limits, maintenance budgets, quota units and frozen workload seeds. Record candidate versions and access constraints without scoring unbuilt optional spikes. | Locked build and conformance baseline are green; corpus, public semantics and measurement contracts are frozen. Approve P0S candidates, owners and a separately estimated selection window. No CORE topology selection is claimed at this exit. |
| P0S · separately estimated · component selection and optional spikes (G0 selection) | P0 baseline and access to candidate artifacts | Storage and query leads. Trial MemWAL and the segment journal on identical admission, physical-fence and replay fixtures. Compare OpenObserve/GreptimeDB trace queries and Lance versus Iceberg/Parquet scans. Capture competitor OpenAPI and repository evidence under Part VI §4. Time-box Ballista partition slicing and Vortex writer/reader reopen only when proposed; schedule Arroyo trials only with a separately commissioned profile. | Select one CORE journal and sealed-read topology. Deliver the capability/cost matrix, evidence and precise deferral/revisit conditions for optional candidates including Enterprise and S2. P1 starts only after this selection; P1–P5 weeks are counted from this exit. |
| P1 · weeks S+1–S+3 · durable slice (G1) | P0 baseline and P0S CORE topology selection | Storage owns two shards, two clients, object store, fenced owners and HA release catalog; native + OTLP → durable receipts → raw release → folded run → projected point/tree page. **The stream-processing lead owns one bounded committed aggregation on the native Rust worker**, including durable restart and same-cut oracle parity, without Ballista, DWS or Arroyo. | Producer ledger agrees under lost replies, failover and replay past WAL GC. Zero accepted loss or unintended event collapse. A new process reads the promised cut. Adapter and storage leads verify producer provenance and receipt-vector boundaries. The stream-processing lead signs off the bounded aggregate after crash/replay and duplicate-publication tests. Compare adaptive and fixed batching with equal durability and run provenance upgrade fixtures. |
| P2 · weeks S+2–S+6 · tree/thread serving (G3) | P1 schema and staged fixture available | Storage supplies the physical trace-data indexes for I02–I08/I13–I16 through Lance. Query and processing implement the logical relations, AST, scoped semijoins, late materialization, fresh owner routing and stable cursors. Run Q01–Q04 and Q08–Q12 against the independent evaluator. | Golden result IDs, ordered pages, aggregates and policy tests match with cold/warm tiers, late corrections and a giant trace. Deliver gateway grammar, scalar search, window/sort and bounded historical joins with local-oracle results. First ship latest failed runs and bounded trace previews on sealed Lance. Compare ordered IDs and response bytes with the exhaustive reader. |
| P2S · weeks S+3–S+8 · bounded processing and repair (G2) | G1 receipt/release interfaces stable. May overlap P2/P3. | Stream-processing lead owns multi-input barriers, bounded joins/windows, watermarks/idleness, TTL and subscriptions, repair ownership and fences, dependency propagation, transitive invalidation, reconciliation and verified handback. Independent QA builds the same-cut batch oracle. | Crash every transition, race fast writes with repair and new events, and verify seven-day-late corrections and downstream subscriptions. Authoritative outputs match the oracle and handback loses no changes. This exit unblocks corrected monitoring. Publish both reason-coded and valid SQL views through the governed validation relation. Qualify per-change uniqueness, two-window moves and sketch replacement before exposing each aggregate. |
| P3 · weeks S+4–S+8 · content search (G3) | P1 release protocol; P0S predicate audit | Index/query. Native Lance text/path first. Add missing coverage/leaf structure, then trial a Lance index extension for failing cases. Implement Q05–Q07 and facet/verification paths. | Zero false negatives for exact supported predicates on the authorized golden corpus; measured scan, native and sidecar cost at equal answers. Keep the least costly path meeting SLO. Storage and index leads persist maintenance progress and verify restart within the per-worker recomputation bound. |
| P4 · weeks S+6–S+11 · monitoring, evaluation and exports (G4) | P2 read contract, P3 for content rules. Corrected dashboards, evaluator triggers and alerts require passed P2S/G2. | Product and governance leads. Deliver investigator workflow, Q13/Q15, versioned rule evaluations, alerts/outbox, feedback and repair-aware metrics. Export ATIF/SFT/RL and the Parquet reference. Qualify Vortex per consumer under Part II §7.1 when selected. | Test duplicate notifications, late evaluation, erased exports, suppressed streams and restore. Gate Q14, issue discovery and external sharing separately. Governance and SRE exercise role revocation, query scan quotas and export job usage. When enabled, Q16 must pass native/MCP parity. Failure-group quality has a separate exit. |
| P5 · weeks S+10–S+14 · hardening and comparative trial (G3/G4) | P2, P2S, P3 and P4 for the measured profile | SRE + independent benchmark owner. 1 TB then 100 TB calibration, mixed-load sweeps, 10× unrelated history, hot-tenant isolation, old random IDs, compaction and DR. Run paired comparisons where an equivalent deployment is accessible. | Publish raw latency distributions, correctness differences, failures, cost ledger, confidence intervals and profile decision. Fix the first bottleneck before scaling. Score quota/telemetry and expansion rehearsals. Run extended AgentLogsBench with a pinned revision, load time, query mix, cold cache, concurrent ingestion, late events and compaction. Evaluation lead separately publishes held-out TRAIL error localization and classification scores with split, labels and version. |
| P6 · qualification window sized after P5 (G5) | Stable slopes and funded environments | Production owner. Physically retain 1 PB per Part I §5, verify the frozen starting layout before the 24 h mixed run, verify populated-catalog failover and recovery, validate the monthly availability objective; review 5 PB model separately. | Release only the passed capabilities/profile. Publish head-to-head claims only for paired workloads that passed §2. No extrapolated 1 PB qualification. Repeat the expansion continuity drill at the 1 PB gate and attach results and residual uncertainty to the 5 PB model. Add retained live-cut replay to the expansion drill for advertised live profiles. |

**First investigation workflow.** The P2 fixture asks for the latest 20 failed runs in one project over 24 hours in the [Q03 total order](#newest-first-execution-for-run-search). Open one trace with bounded previews, then search the full authorized output for an error after byte 65,536. P2 verifies the ordered page and tree against the sealed scan. P3 verifies the complete literal search. Repeat after inserting a tied timestamp, correcting an earlier failure and revoking a field. Record bytes and object requests as well as client time to the first complete page, the chosen tree and the matching span. P5 applies the existing comparative protocol to equivalent projections.

**Experiment sequence.** Test adaptive flush on the reference journal before comparing NVMe. Qualify live operators against the same sealed result before enabling them. Measure I01 negative filters, JSON sidecars and shadow Vortex independently against their exact or native baseline. P4 delivers MCP only for declared tools and qualifies semantic failure grouping as a separate product capability. Each decision records its owner, tested version, cost and rollback or equivalent fallback.


#### Requirements, owners and release gates

| Gate | Accountable work package | Required evidence and consuming capability |
|---|---|---|
| G0 · baseline and select | P0 and P0S, storage/query leads with Rust platform and QA | P0 supplies the locked build, provider/Flight SQL conformance and frozen SQL/profile/measurement matrix and fixture seeds. P0S supplies the journal/fence choice, storage and comparator trials and enabled profile matrix, with optional spike outcomes or dated deferrals. |
| G1 · admit, publish and one bounded aggregate | P1, storage lead plus stream-processing lead, CORE | Native/OTLP input, recoverable receipts, two-partition sealed publication and a remote authorized read. Reconcile the client ledger after failover. Verify producer and instrumentation provenance, exclusive vectors and token outcomes. The stream-processing lead supplies durable-restart, duplicate-suppression and same-cut oracle evidence for the bounded aggregate. |
| G2 · continuously compute | P2S, stream-processing lead. Independent QA maintains the batch oracle. | STR-01–06, PUB-02 and the continuous-definition portion of SQL-01–03. Match bounded joins, windows, subscriptions and corrected rows to the oracle at the same cut through all arbitration races. CORE owns this gate for its advertised subset. Validate the user SQL normalized and invalid views under retraction/replay. |
| G3 · query and upgrade | P2, P3 and P5, query lead with storage | SQL-01–03 snapshot/catalog reads, query plans, pagination, job lifecycle and cancellation, upgrades and access enforcement. Test CORE's bounded subset and the OBSERVABILITY read/search surface individually. Test window/sort/UDF capability responses, bounded and optional distributed joins, scalar search, scan metering and maintenance restart. |
| G4 · consume and govern | P4 and P5, product and governance leads | CORE export jobs, privacy, revocation and restore. For OBSERVABILITY qualify Q13/Q15, rule run lineage and corrected dashboards after G2. Record each export representation and optional capability separately. Verify role/attribute revocation during pagination/export and reconcile export usage records. |
| G5 · qualify the deployment | P6, production owner and independent benchmark lead | A signed initial-layout comparison, physically populated 1 PB environment, 24-hour mixed trial and fault evidence for the exact claimed profile. Comparisons use Part V §2 and a separately identified baseline. Repeat the stored progress, cost attribution and expansion-compatibility fixtures in the declared failure domains. |

**Scope and staffing.** Fourteen elapsed weeks from the P0S exit through P5 is a planning hypothesis for overlapping work with the named staff. Kickoff-relative elapsed time adds the two-week P0 baseline and the P0S window; a longer P0S window requires a revised staffing plan. Estimate P0S selection effort and each optional spike independently rather than charging them to the two-week P0 baseline. P6 needs a separate funded environment and window. Estimate the increments below independently after the G0/G1 trials. Engineer-weeks count effort on the chosen scope, exclude procurement, waiting and the G5 run, and cannot be added to infer a delivery date.

| Scope | Indicative planning allowance | Owner and admission decision |
|---|---|---|
| CORE | 10–14 weeks after the P0S exit through evidence preparation, conditional on staffing and passing G1 | Storage, stream and query leads. Direct Rust, HA metadata, one durable journal, sealed reads, bounded processing and baseline exports. |
| OBSERVABILITY | 4–8 additional engineer-weeks for the first investigator/dashboard slice. Size full deterministic parity after fixture coverage is known. | Product/query. Report the supported common Q01–Q13 and deterministic Q15 workflows. A full claimed profile must pass its entire declared suite. Issue discovery and external sharing each need an explicit enablement, owner and independent evidence. |
| MCP and FAILURE_GROUPS | Estimate the gateway separately from embedding compute, clustering quality evaluation and governed indexes | Product/query owns native tool parity. Governance and evaluation own policy-scoped witnesses, reproducibility, quality and investigation outcomes. |
| RAY_ACTORS | 2–5 additional engineer-weeks for the qualified deployment trial | Platform. Test actor placement, failover, rescale, endpoint parity and durable replay. RAY_GATEWAY has a smaller independent transport-parity trial. |
| VORTEX_EXPORT | 1–3 additional engineer-weeks per initial consumer integration | Export lead. Pass independent reader, schema, checksum, recovery and paired economic tests against Parquet in Part II §7.1. |
| VORTEX_SHADOW and PRELIMINARY_STREAM | Estimate separately after the G0/G1 conformance probes | Storage/query owns hot-shadow fidelity and rollback. Ingestion/query owns stream gap recovery and committed reconciliation. |
| AI_SEARCH | 3–7 additional engineer-weeks for a labeled pilot. Size productization after quality/cost results. | Search and evaluation leads. Require evidence-scoped matches, privacy, held-out quality, latency and costs before enabling Q14. |
| LIVE_MEMWAL, FAST_ARROYO, DISTRIBUTED_JOIN, RUST_ONLY, ACCELERATOR | Separate estimates after each feasibility trial | Storage/query owns the hot-cut tests, streaming owns Arroyo recovery, query owns Ballista slicing, platform owns the Rust-only catalog, and the serving owner owns each accelerator. Report each disabled profile. |

CORE can reach its own production gate independently of LangSmith parity, Ray, live indexed MemWAL reads, issue discovery, sharing, Vortex and AI search. A public comparison names the intersection actually tested and identifies each material product gap.

P0 measures per-class event sizes and the capture mix using §5.1. P0S/G0 selects candidate journal semantics for prototyping; P1/G1 qualifies the selected implementation. P1 verifies segment receipts and recording completion under an interrupted upload. In P5, compare journal media at scale only if the stage measurements in §4.3 justify that trial. Section numbers in this paragraph refer to Part II.

P0S compares the network routes in §4.1 against the same ingestion binary. P1 ships the direct path and tests the optional forwarding gateway. For the actor-hosted trial, the Rust team packages the admission and projection libraries with batch-level bindings. The platform team configures Serve, supervises the Core actor pool, and tests scale-down and recovery using §4.2. Advertise the actor profile and its gRPC endpoint after their respective acceptance tests pass.

P0 must define a separately observable 2-shard conformance fixture, and P0S/P1 must execute it against the selected candidate: inject a delayed end event while the first shard freezes, kill its owner immediately after ACK, move routing, force WAL cleanup after legal archival, then page the same release from a second client. Assert one receipt per accepted unit, the expected span revisions, identical pages and no unauthorized payload. Bundle the failing phase, source manifest, cut and `EXPLAIN` with the result. This single test decides more about a Lance-first design than an insert-throughput microbenchmark.

### 2. Definition of “better than LangSmith”

Separate **public reference**, **engineering objective** and **measured comparison**. The published SmithDB figures below are service measurements. They do not disclose a fully reproducible workload, hosting cost, cache distribution or identical end-to-end boundaries. They guide initial budgets. A comparison on synthetic targets alone cannot establish a win. [SmithDB published latency table](https://www.langchain.com/blog/introducing-smithdb)

| Workload | SmithDB published reference | Proposed absolute design target in matching percentile, ms | What the trial actually times |
|---|---:|---:|---|
| Whole trace tree | P50 92 / P99 595 ms | 75 / 475 | All nodes and selected fields received; report first-page and full-tree times independently. |
| Single run | P50 71 / P99 358 ms | 55 / 285 | Identical projection by ID, stratified by UUID type; include optional body retrieval as another cell. |
| Run filters | P50 82 / P99 434 ms | 65 / 345 | First complete ordered page, then all pages. Fix time range, selectivity, sort and scope. |
| Trace ingestion | P50 630 / P99 1,470 ms | 500 / 1,175 | Same logical trace and payload; report client ACK, durable ACK when verifiable, queryable run and indexed receipt separately. |
| Full text | P50 400 / P99 870 ms | 320 / 695 | Field, analyzer, caps, coverage, candidate count, payload inclusion and match ordering fixed. Complete-literal mode has a separate budget. |
| Thread filtering | P50 131 / **P95** 268 ms | 105 / **215** | Same thread/window and page; return identical included fields. Collect P99 independently on both sides. |

##### Engineering budgets behind the speed gate

The absolute targets above are the published references multiplied by 0.80 and rounded to 5 ms. Three cells round upward to between 0.80× and 0.82× (75/92, 105/131 and 215/268). The speed gate below is stricter than those point values in two ways. It tests the simultaneous one-sided **upper** bound of a measured candidate/baseline ratio. Its four primary cells are P95, and the public table supplies a P95 reference only for thread filtering.

With the planned precision (two-sided 95% relative half-width ≤10% at P95) and four Bonferroni-adjusted one-sided 98.75% bounds, the upper bound sits about 11% above the point ratio (10% × 2.24/1.96). A candidate whose true ratio is 0.80 will almost always fail. To pass with the planned sample, the point ratio must be about **0.72 or lower**. Engineering budgets for the four primary cells are therefore set at **≤0.70× the baseline P95 measured in the excluded pilot** for the same cell, cache state and projection, and are frozen with the registration. The absolute values in the table remain orientation figures for early design. They are not the acceptance budget. Record the pilot P95 baselines beside the P50/P99 references before the scored trial.

The published ingestion figure does not state its end boundary. Until a matched boundary is verified, the 500/1,175 ms row applies to client-visible ACK. ACK→queryable and ACK→indexed are governed by the freshness tier the deployment has qualified (Part I §5) and are reported as separate cells.

**Benchmark protocol.** Preregister distributions, feature requirements, reference environment, cost schedule and thresholds. Generate a deterministic ground-truth corpus with signed manifest, input timestamps, run and trace sizes, overlapping turns, restricted users, partially sampled spans, multiple agent sources, seven-day-late feedback, repeated JSON, 1/16 MiB payloads, Cyrillic, random/time-coded IDs, retries and corrections. Use v0.5's 100 active tenants, 25% hot tenant, 64 interactive clients, four background scans, eight continuous jobs and 100k logical events/s for the production profile. Run a common load sweep that both systems can admit, plus a saturation sweep. Include 0-hit, rare and common terms, correlated false matches and K ties. Freeze the ingest event-to-run conversion ratio and the exact projection for each fixture.

**Pairing and sample plan.** The independent benchmark owner preregisters each endpoint, edition, corpus and seed, projection, selectivity, cache treatment, deadline, offered workload and cost perimeter. The experimental unit is an independently initialized pair of environment-runs within a matched time window. Reinitialize between pairs, randomize A/B versus B/A order, and pair by input seed, offered arrival trace, load and time stratum. Use an outside client in the same region, open-loop arrivals, equivalent access/retention, concurrent writers and encryption. Record the resource and cache controls each operator can verify. If pairs share an environment or day-level shock, use that deployment/day as the outer cluster and count independent clusters toward the minimum.

Run an excluded pilot to estimate temporal dependence and variance. Before the scored trial freeze the time-block length, independent pair/cluster count, per-cell request minimum and precision for P95 and P99. Starting floors are 20 independent pairs per scored cell and 10,000 offered requests per system per cell for a P99 claim, spread across pairs. At 10,000 observations a continuous P99 has about 100 expected exceedances before censoring or correlation. Use pilot simulations to raise both counts until the planned two-sided 95% ratio interval has relative half-width at most 10% for P95 and 15% for P99. Publish the fixed sample budget and completion rule. A finished cell outside its precision target is inconclusive. A new powered trial receives a new registration.

**Inference.** Compute candidate/baseline quantile ratios on the same prespecified mixture, weighting pairs equally and using the same query-class weights on both sides. Use a hierarchical paired block bootstrap with at least 10,000 resamples. Resample outer pairs/clusters together and then aligned contiguous arrival blocks within each pair, keeping A/B pairing and time dependence intact. Freeze the four primary P95 cells (full trace, single run, scoped run filter, phrase search). Require all four to pass; use simultaneous one-sided 95% familywise upper bounds, implemented as four Bonferroni-adjusted one-sided 98.75% bounds. Publish individual intervals, raw blocks and sample counts. Prespecify the finite secondary guardrail family and use the same Bonferroni rule at 5% across its tested endpoint–percentile cells. Label exploratory cells separately.

**Failures and equivalence.** Count every offered logical operation, with original deadline, attempts and eventual disposition. Retries add to the logical latency and cost. Report timeouts, rejections, incomplete/wrong/unauthorized answers and unsupported operations separately. Wrong or unauthorized answers fail correctness. For scored cells require complete correct answer rates of at least 99% for each system and candidate success within 0.1 percentage point of baseline. Treat timeouts as right-censored at the declared deadline. If unsuccessful operations prevent identification of the target all-offered latency quantile, report an identifiable bound with its assumptions or mark it unestimable. A success-only diagnostic cannot qualify the cell. Unsupported semantics get a disclosed gap. Preserve aborted runs and paired partners. Only a preregistered external harness failure can invalidate a pair; retain its raw logs and reason, replace the whole pair under the frozen rule, and report both versions. Product crashes and saturation remain scored failures. An opaque cache yields a purchased-tier observation. Unverified equivalent ACK durability precludes a comparative durable-ACK, equivalent-durability freshness or TCO claim.

**Economic perimeter.** Use fully loaded customer total cost of ownership (TCO) for the scored ratio over the same retention period, replicated durability, availability, support hours, workloads and successful query quality. Include platform invoices, required self-operated infrastructure, staffing/on-call at a common rate, support, ingress/egress, indexes, compaction, backup and recovery. Document shared-cost allocation, currency, region, discounts, amortization and sensitivity. Count bundled items once. Report invoice price and observable infrastructure-only costs as separate diagnostics. An undisclosed material price/operating input or unmatched durability leaves the TCO ratio unverified.

| Decision | Proposed gate and evidence |
|---|---|
| Functional parity for deterministic tracing | All comparable Q01–Q13 cases and non-AI monitoring workflows in Q15 match the independent authorized expected result on their **common semantics**. Use compatibility fixtures on both sides. Publish unsupported cases, different defaults and skip reasons. AI search, issue discovery and disabled external sharing each get a disclosed status; a feature outside the passing profile cannot support a full-product claim. |
| Speed | For all four primary P95 ratios, require the simultaneous upper bound ≤0.80. For the preregistered secondary interactive cells require simultaneous P95 and P99 upper ratios ≤1.10. Require sufficient precision, semantic equality and the success-rate criteria above. Report warm and cold strata separately when controlled. |
| Freshness and operability | Proposed ACK→other-client committed run P95 ≤2 s, ACK→indexed lexical hit P95 ≤3 s for configured live fields, rule/metric lag per Part I. The first two figures apply to freshness tier F2, or to F1 where demonstrated (Part I §5); a CORE-only deployment discloses the cell as out of profile. Under comparable durability and traffic, ingest ACK P95 and searchable lag P95 must each remain within 1.10× baseline. If vendor durability cannot be matched, publish client-visible timing only. Require backlog drain and isolated small-tenant tail during heavy queries, failover and recovery. |
| Cost | At matched retention, durability, service SLOs and answer quality, require customer TCO per million logical events ≤0.90× baseline on the registered perimeter. Report cost per thousand successful query pages and complete-literal search separately. Publish sensitivity and qualify only comparable, documented costs. |
| Capability advantage | Demonstrate complete authorized literal search for a URL, numeric code and deep multilingual payload with scan-equivalent answers and visible extra cost; stable user/trace pagination under concurrent writes; cross-agent evidence navigation; corrected dashboards and reproducible, revocable learning exports. Test each against the public contract or a live baseline before claiming a product difference. |
| AI and operator experience | For AI predicates, prelabel at least 300 diverse cases, include subagent-only evidence, hold out test cases and report precision/recall, missed populations, latency, cost and abstentions. For the investigation workflow, run paired blinded incident tasks and report time to correct root cause, success rate and errors. No subjective feature-parity claim from a storage benchmark. |

**Decision record.** A slower class, unavailable deployment, incompatible query or unverified price stays visible in the scorecard. Name the winning workload, edition, dataset, scale and date in any release statement. The architecture is ready for a prototype. Physical PB capacity, service SLOs, OSS distributed recovery and comparative superiority remain qualification outcomes.

### 3. Requirement traceability

Seven requirement families are stated as ranges in Part I and are never defined one identifier at a time: SCALE-01–03, SQL-01–03, STR-01–03, STR-04–06, BAT-01–04, ML-01–02 and ML-03–05. Until a later edition splits them, each range is accepted or rejected **as a unit** against the pass condition in its row, and a test report cites the range, not an individual number. SEC-02 had no named gate in v0.11 and is assigned below. The matrix is the index for the G0–G5 evidence bundles. It adds no requirement.

| Family | Defined in | Primary gate | Accountable role | Note |
|---|---|---|---|---|
| IMPL-01 | I §2 | G0, then per advertised profile | Rust platform | Bill of materials, licence review and locked build. |
| ING-01–06, ACK-01 | I §2 | G1 | Storage/runtime and adapters | ING-06 route parity also gates `RAY_GATEWAY` and `RAY_ACTORS`. |
| EVT-01–05 | I §2 | G1; EVT-05 erasure cases re-exercised at G4 | Storage/runtime; governance | Identity-horizon populations re-measured at G5. |
| STO-01–06, PUB-01, GOV-01 | I §3 | G1 publication; G3 indexes and reads; G4 deletion and holds | Storage; query; governance | STO-06/SCALE-05 populations at G5. |
| STR-01–03 | I §3, range | G2 | Stream-processing lead | Accepted as a unit. |
| STR-04–06, PUB-02 | I §3, range | G2 | Stream-processing lead; independent QA oracle | Accepted as a unit. Includes the cross-query fixture in II §6. |
| SQL-01–03 | I §3, range | G2 for continuous definitions; G3 for snapshot reads and jobs | Query lead | Accepted as a unit per mode. |
| BAT-01–04 | I §3, range | G3; distributed shuffle only under `DISTRIBUTED_JOIN` | Query lead | Accepted as a unit. |
| ML-01–02, ML-03–05, ML-06 | I §3 | G4 | ML/platform governance; export lead | Ranges accepted as units. ML-06 per export representation. |
| SEC-01, SEC-03, SEC-04 | I §4 | G3 enforcement; G4 revocation | Query lead; governance | Delivery-time checks in II §8.1. |
| SEC-02 | I §4 | **G1** for encryption in transit and at rest, key scope and ingress limits. **G4** for the subject/artifact inventory, erasure by key destruction and restore. | Storage/runtime; governance | New gate assignment in v0.12. |
| OPS-01–05 | I §4 | G3 for OPS-05 upgrades; G4 for restore order; G5 for OPS-01–04 at scale | SRE; production owner | Process-loss drills begin at G1. |
| SCALE-01–03, SCALE-04, SCALE-05 | I §5 | G5 | Infrastructure and service owner | SCALE-01–03 accepted as a unit. Calibration at 1 TB and 100 TB. |
| JSON-01–20 | I §6.1 | G3; JSON-16 only with a replica; JSON-17 re-exercised at G4 | Index/query | Individually defined. |
| SCH-01–73 | I §6.2 | G3; SCH-59–73 re-exercised at G4 | Query; governance | Individually defined. |
| DWS-01–12 | I §6.3 | `ACCELERATOR` admission only | Serving owner | Not a CORE gate. |
| MON-01–03 | III §3 | G4, after G2 | Product/observability | `OBSERVABILITY` profile. |
| Q01–Q13, Q15 | [III §2 scenarios](#query-acceptance-scenarios) | G3 reads; G4 monitoring consumers | Product/query | `OBSERVABILITY`. Q14 under `AI_SEARCH`; Q16 under `MCP`. |
| I01–I19 | [IV §2 qualification decisions](#index-qualification-decisions) | G0 matrix; G3 per index | Index/query | I17 optional, I18 deferred, I19 internal. |
| V01–V09 | v0.12 review | As located in the v0.12 table | Owners of the amended sections | Corrections. Not a new requirement family. |

### 4. Risk register and artifact provenance

The register lists the risks most likely to change a decision in this document. Each has a fallback that the design already specifies. Review it at every gate exit. External statements were checked on 22 November 2026; the comparison document holds the sources and their verification status.

| Risk | Why it matters now | Trigger to act | Fallback already specified |
|---|---|---|---|
| R1 · MemWAL maturity and naming churn | The Lance MemWAL specification is still titled experimental. Public type names changed across recent majors, and LanceDB v0.41.0 is reported to rename its LSM interface after the realtime engine. | A P0S fixture fails on admission, physical fencing or bounded collection, or an upgrade changes on-disk MemWAL state. | Object-plus-catalog segment journal (II §4); sealed reads only. |
| R2 · Lance release cadence | Lance published major versions roughly monthly through 2026: v7.0.0 was current in the project's May newsletter and 14.0.x in November. The project separates SDK/API versions from file-format versions. | A needed fix lands only in a newer major, or two data paths need different majors. | Dependency policy (II §2): one pinned family per binary, a stable pinned `data_storage_version`, an isolated worker across versioned Arrow IPC and an upgrade lane with on-disk fixtures. |
| R3 · Catalog write saturation | Receipts, fresh sealing, arbitration and quota settlement all commit to one HA catalog. | Any commit class exceeds its frozen budget, or serialization aborts rise under failover. | Lease, batch or shard by domain (II §8.1); lower the freshness tier (I §5). |
| R4 · Freshness versus sealed-first | Competitive freshness needs F2 or a measured F1. | F1 cannot hold its tier without growing compaction debt, or a `LIVE_MEMWAL` operator fails equality with the sealed result. | Publish F0/F1 and disclose the freshness cell as out of profile (V §2). |
| R5 · Repair storms and cross-query fan-out | One late bulk correction can dirty many keys and dependent queries. | Oldest dirty key or outbox age exceeds the repair SLO, or per-tenant fan-out reaches quota. | Repair ownership persists, backpressure applies and downstream coverage stays explicit (II §6). |
| R6 · Optional engines with uncertain trajectories | Arroyo is pre-1.0 and has been developed inside Cloudflare since its April 2025 acquisition. The last tagged release found in this review was v0.15.0 of December 2025, from secondary sources. Its documentation is listed at doc.arroyo.dev, so the `www.arroyo.dev/docs` links in this document need rechecking when the profile is commissioned. | A deferred profile is proposed for commissioning. | Bounded Rust worker for committed results; every optional engine stays behind its gate (II §1). |
| R7 · Unstable input conventions | The OpenTelemetry GenAI conventions remain at Development status and moved repositories in June 2026. ATIF advanced to v1.8 while several third-party implementations still emit v1.7. | A producer upgrades its instrumentation, or a consumer requires a different ATIF revision. | Named, pinned mappings and per-version adapters (I §§2–3, II §§3 and 7). |
| R8 · Comparators move faster than the trial | SmithDB became available for self-hosted LangSmith during 2026. Brainstore, Langfuse and Arize adb each published material changes within the year. | A registered comparison cell no longer matches the comparator's current edition. | Preregistration names edition and date; a changed edition is a new registration (V §2). |
| R9 · Qualification funding and access | The 1 PB run, a licensed comparator and an independent benchmark owner are external dependencies. | Any of them is unavailable at the P5 exit. | Release only passed profiles; make no extrapolated 1 PB or comparative claim (V §§1–2). |
| R10 · Licence and distribution constraints | Phoenix is under Elastic License 2.0, several comparators are proprietary, and a public container image is not a licence grant. | Embedding, redistribution or hosted use of a third-party component is proposed. | Licence review in the P0 bill of materials (IMPL-01). |

**Artifact provenance.** Five links in this document point to files in a private ChatGPT library: the v0.8 design, the adoption review, the v0.3 platform requirements, the v0.7 gap review and `Agent_Trajectory_Audit_Evidence_v0.7.zip`. They resolve only for the account that created them. Another reader cannot open the baseline that this edition extends or the audit archive whose SHA-256 is recorded in Part VI §4. The links are retained as identifiers. Before P0 exits, the document owner copies each artifact to the team's write-once evidence store under the Part VI §4 capture rules, records its retrieval URI and SHA-256 here and replaces the private links. Until then, statements that depend on those artifacts carry the status *recorded, not independently retrievable*.

## Part VI — LangChain repository audit

*Evidence appendix. Repository dispositions belong to the historical v0.6 inspection. Section 4 identifies the preserved artifacts, their limits and the procedure for a new capture.*

### 1. Where agent tracing is implemented

The inventory covers the public repositories under the linked GitHub owner `langchain-ai`, including archived repositories and forks. The v0.6 audit reported that an all-pages GitHub REST listing returned **270 distinct repositories**. All 34 names containing `langsmith` received an individual disposition, as did `smithtune`, `smith-utils` and the relevant differently named projects. The full roster follows below. Evidence includes repository metadata for all 270, root or nested READMEs where available, selected source trees and targeted implementation files. This was source inspection; no producer, cloud service, SDK or evaluator was run. [Organization](https://github.com/langchain-ai) · [Repository listing](https://github.com/orgs/langchain-ai/repositories)

| System boundary | Source finding | Change to our design |
|---|---|---|
| Agent capture on developer machines | The shared TypeScript plugin records hook events locally; a worker sends them later. Agent-specific repositories translate Codex, Claude Code and Cursor events. OpenCode and Pi have their own producers. | Add a Rust native hook envelope and an OTLP adapter. Keep device spool position, source session/turn, tool attempt, subagent lineage and content policy. Surface device-captured, sent, server-accepted and indexed separately. Test a crash after local capture and a retry after server commit. [Shared implementation](https://github.com/langchain-ai/langsmith-plugins-base) · [Codex adapter](https://github.com/langchain-ai/langsmith-codex-plugins) · [Pi adapter](https://github.com/langchain-ai/langsmith-pi-extension) |
| SDK instrumentation | Python and JS expose trace trees and tracing helpers. Java includes a tracing API and OTel exporter; Go includes provider instrumentation and a buffered tracing sink. The previous combined SDK repository is archived. | Use licensed synthetic fixtures from all four clients; test W3C propagation, nested children, async streaming chunks, token/cost updates and capture-off. Support standard OTLP at the Rust gateway. A native SDK integration requires a declared compatible endpoint and behavior. [Python](https://github.com/langchain-ai/langsmith-python) · [JavaScript](https://github.com/langchain-ai/langsmith-javascript) · [Java](https://github.com/langchain-ai/langsmith-java) · [Go](https://github.com/langchain-ai/langsmith-go) |
| Collector and multimodal instrumentation | The archived Go collector-proxy accepts OTLP/HTTP, translates and queues run data. Its handler enqueues onto a Go channel and returns HTTP 202. The voice examples exercise speech-to-text, LLM and text-to-speech spans. | Use the wire shapes and voice timelines as test cases. A locally accepted/queued send cannot satisfy the framework's durable receipt. Test audio content restrictions, partial streams, first token versus first audio and attachment redaction. [Collector handler](https://github.com/langchain-ai/langsmith-collector-proxy/blob/352bc8645a0345908ab03f0180716ece9d065d1b/internal/handler/traces.go) · [Voice examples](https://github.com/langchain-ai/voice-agents-tracing) |
| Investigation and load testing | The Go CLI includes run/trace queries, v2 selection and separate stats logic. SDK load tests exercise tracing and evaluation. The skills, trace scripts, deprecated Fetch CLI and archived MCP server expose different consumer workflows. | Add a scriptable query/trace export workflow to the API tests. Replay representative request mixes and measure enqueue time, durable ACK, other-client visibility and exact search independently. [CLI query implementation](https://github.com/langchain-ai/langsmith-cli/blob/ac00d038e2dec10de13f6a83acb3ea0fb6553162/internal/cmd/trace_query.go) · [SDK benchmark](https://github.com/langchain-ai/sdk-load-test) · [Trace scripts](https://github.com/langchain-ai/langsmith-trace-scripts) |
| SmithDB deployment integration | Helm contains ingestion, query, compaction, worker and cluster-manager templates and monitoring assets. Terraform documents provisioning the SmithDB bucket and metastore, then independently enabling ingestion, optional historical migration and query routing. The public organization listing contains no repository named `smithdb`, `smithdb-integration` or `smithdb-integrations`. This audit located integration artifacts and public clients; it did not establish a reusable release of the SmithDB server. | Include v2 client/API integration and a licensed self-hosted service as separate comparator options. Roll out mirrored admission, optional backfill, shadow read comparison and read cutover with independent rollback. Let the owner of the data format control object expiry. The chart's license applies to its files; verify service image entitlement independently. [Helm templates](https://github.com/langchain-ai/helm/tree/95e72736397c5813b411ece75f2f8e0e064fe9cf/charts/langsmith/templates/smithdb) · [Terraform module](https://langchain-ai.github.io/terraform/modules/aws/SMITHDB.html) |
| Data portability and lineage | `langsmith-migrations` contains trace migrations for Langfuse, Phoenix and MLflow. The separate instance-to-instance migration tool documents long-lived trace scope and a SmithDB-only limitation: the queried run does not expose the individual tier to this tool. It falls back to project tier, which can skip individually upgraded traces. | Export retention/hold provenance explicitly, provide resumable cursors and checkpoints, and verify source/destination counts and digest differences by time window. Model unknown source tier and policy-approved exceptions. [Trace migration adapters](https://github.com/langchain-ai/langsmith-migrations) · [Instance migration tool](https://github.com/langchain-ai/langsmith-data-migration-tool) |
| Evaluation and training | AgentEvals supplies trajectory comparisons; OpenEvals provides general evaluation patterns. SmithTune is an MIT-licensed beta Python CLI. Its source queries roots through the public run API, selects trajectories from recorded examples, curates examples, prepares supervision and evaluates replay. The call's tool schema and the assistant message selected for loss matter. | Add a Rust export profile for whole trajectories plus per-call tool availability and target mask. Use offline SmithTune-shaped fixtures; provider training, model calls and deployment are outside the tracing server. [AgentEvals](https://github.com/langchain-ai/agentevals) · [OpenEvals](https://github.com/langchain-ai/openevals) · [SmithTune reference](https://github.com/langchain-ai/smithtune/blob/c95280d120ad3fa8e5b0c3158f4b8434f82c1ab1/docs/reference.md) |

**Status note, 22 November 2026 (v0.12).** The dispositions above are the historical v0.6 inspection and are not rewritten. Two facts have since moved. LangChain's documentation now describes SmithDB as an opt-in datastore for self-hosted LangSmith on Kubernetes, from LangSmith 0.16 on AWS EKS and GCP GKE and from 0.17 on Azure AKS. It needs a dedicated PostgreSQL metastore, object storage and ingestion, query, compaction and cluster-manager services, and a new 0.17 installation can run without ClickHouse. A `langchain/smithdb` container image is also listed on Docker Hub. Neither fact establishes a source release or a licence for independent use. The comparator options in the SmithDB row therefore stand, and the self-hosted option is now documented by the vendor instead of inferred from Helm templates. Recapture both under the P0 evidence procedure in §4. [Self-hosted SmithDB](https://docs.langchain.com/langsmith/self-host-smithdb) · [Docker Hub listing](https://hub.docker.com/r/langchain/smithdb)

**SmithTune interoperability fixture.** Use a two-turn trajectory with two assistant calls, changing tool schemas between calls, one tool failure followed by a successful retry, a context-compaction marker and a held-out sibling trajectory. Export source run/trace IDs per assistant message, tool availability as known-empty/known-list/unknown, selected assistant targets, example membership and frozen splits. Group train/test by thread/continuation family. Compare masks and replay prefixes against the pinned SmithTune supervision/replay logic on supported text/tool examples. Verify that a missing per-call tool inventory, uncaptured context or unsupported media records a reason. Re-run the export after a late score, a restart and a revocation. Expose the current permission to distribute as a separate status from the historic dataset fingerprint. [Source selection](https://github.com/langchain-ai/smithtune/blob/c95280d120ad3fa8e5b0c3158f4b8434f82c1ab1/src/smithtune/triage_source.py) · [Target selection](https://github.com/langchain-ai/smithtune/blob/c95280d120ad3fa8e5b0c3158f4b8434f82c1ab1/src/smithtune/supervision.py) · [Replay](https://github.com/langchain-ai/smithtune/blob/c95280d120ad3fa8e5b0c3158f4b8434f82c1ab1/src/smithtune/evaluation/replay.py)

**Historical API cross-check.** v0.6 recorded 426 path templates across the wider product in its downloaded OpenAPI snapshot (recorded SHA-256 `b7e10eb79a4a2fc7f7a4f65ca319e564b9a4eb4a494c385e2cd50653076b3ad8`). In addition to the seven storage workload families, it exposes grouped run stats, project and single-thread stats, user activity, shared thread message streaming, shared dataset experiment runs, chart previews, bulk-export run status, issue and insight/cluster drilldowns. Contracts Q09–Q15 cover these at the appropriate product layer. Q10+Q11 include the shared experiment query. Q13 includes project metadata, filter validation and chart previews. Q15 includes export history, cluster → matching runs, issue → trace and rule logs. The snapshot is a source artifact for tests; membership of a REST path alone does not identify its private database. [OpenAPI](https://docs.langchain.com/langsmith/langsmith-platform-openapi.json) · [SmithDB migration specification](https://docs.langchain.com/langsmith/smithdb-sdk-migration)

### 2. Repository-by-repository decisions

The v0.6 inspection reported 263 readable root or nested READMEs and inspected file trees for 60 repositories. The 7 without a located README were screened from metadata and their file trees. Repository naming and organization membership refer to the inventory date. License identifiers below are GitHub repository metadata; “unclassified” requires review of the actual files before code reuse. Archived status, fork status and maintenance notices are distinct.

| Public repository | License / status | Relevance to the framework |
|---|---|---|
| [agent-evals](https://github.com/langchain-ai/agent-evals) | unclassified, archived | Evaluation scripts, benchmarks or examples. Candidate quality fixtures with an explicit source and score version. |
| [agent-protocol](https://github.com/langchain-ai/agent-protocol) | MIT | Runtime protocol or agent deployment. Auxiliary source of producer payloads, outside the trace store. |
| [agentevals](https://github.com/langchain-ai/agentevals) | MIT | Trajectory or application evaluators. Use deterministic and judged examples as separate oracles. |
| [ai-evals-hw-langsmith](https://github.com/langchain-ai/ai-evals-hw-langsmith) | unclassified | Course, cookbook or workshop. Use selected trace-to-evaluation examples as product scenarios. |
| [arrow-rs](https://github.com/langchain-ai/arrow-rs) | Apache-2.0, archived, fork | Columnar/query engine, fork or example. Evaluate upstream libraries for scan, projection or maintenance. Repository presence alone gives no evidence of a SmithDB-specific execution plan. |
| [auto-evaluator](https://github.com/langchain-ai/auto-evaluator) | unclassified, archived | Evaluation scripts, benchmarks or examples. Candidate quality fixtures with an explicit source and score version. |
| [claude-code-evals](https://github.com/langchain-ai/claude-code-evals) | unclassified | Evaluation scripts, benchmarks or examples. Candidate quality fixtures with an explicit source and score version. |
| [cookbooks](https://github.com/langchain-ai/cookbooks) | MIT | Investigation, monitoring and evaluation scenarios for end-to-end acceptance. |
| [Cursor-LangSmith-Integration](https://github.com/langchain-ai/Cursor-LangSmith-Integration) | unclassified, archived | Historical agent tracing integration. Retain legacy import examples and compare with current hook plugins. |
| [datafusion](https://github.com/langchain-ai/datafusion) | Apache-2.0, archived, fork | Columnar/query engine, fork or example. Evaluate upstream libraries for scan, projection or maintenance. Repository presence alone gives no evidence of a SmithDB-specific execution plan. |
| [datafusion-example](https://github.com/langchain-ai/datafusion-example) | unclassified, archived | Columnar/query engine, fork or example. Evaluate upstream libraries for scan, projection or maintenance. Repository presence alone gives no evidence of a SmithDB-specific execution plan. |
| [datafusion-example-emil](https://github.com/langchain-ai/datafusion-example-emil) | unclassified, archived, fork | Columnar/query engine, fork or example. Evaluate upstream libraries for scan, projection or maintenance. Repository presence alone gives no evidence of a SmithDB-specific execution plan. |
| [datafusion-materialized-views](https://github.com/langchain-ai/datafusion-materialized-views) | Apache-2.0, fork | Columnar/query engine, fork or example. Evaluate upstream libraries for scan, projection or maintenance. Repository presence alone gives no evidence of a SmithDB-specific execution plan. |
| [deepagents](https://github.com/langchain-ai/deepagents) | MIT | Runtime or framework source. Use nested graph, model, tool and agent events as producer fixtures. |
| [deepagentsjs](https://github.com/langchain-ai/deepagentsjs) | MIT | Runtime or framework source. Use nested graph, model, tool and agent events as producer fixtures. |
| [delta-rs](https://github.com/langchain-ai/delta-rs) | Apache-2.0, archived, fork | Columnar/query engine, fork or example. Evaluate upstream libraries for scan, projection or maintenance. Repository presence alone gives no evidence of a SmithDB-specific execution plan. |
| [docs](https://github.com/langchain-ai/docs) | MIT | Platform contract or plugin directory. Use for integration discovery and version changes. |
| [fleet-deepagents-export](https://github.com/langchain-ai/fleet-deepagents-export) | MIT | Runtime protocol or agent deployment. Auxiliary source of producer payloads, outside the trace store. |
| [google-adk-realtime-deepagents-example](https://github.com/langchain-ai/google-adk-realtime-deepagents-example) | unclassified | Streaming voice workload. Exercise message order, audio attachment coverage and latency definitions. |
| [helm](https://github.com/langchain-ai/helm) | Apache-2.0 | Self-host control, SmithDB integration and infrastructure sizing. Test deployment and read cutover with an authorized comparator. |
| [hyperloglog.rs](https://github.com/langchain-ai/hyperloglog.rs) | MIT, fork | Statistical sketch candidate. Quantify error, mergeability and behavior under retractions. |
| [intro-to-langsmith](https://github.com/langchain-ai/intro-to-langsmith) | MIT | Course, cookbook or workshop. Use selected trace-to-evaluation examples as product scenarios. |
| [langchain](https://github.com/langchain-ai/langchain) | MIT | Runtime or framework source. Use nested graph, model, tool and agent events as producer fixtures. |
| [langchain-plugins](https://github.com/langchain-ai/langchain-plugins) | MIT | Platform contract or plugin directory. Use for integration discovery and version changes. |
| [langchainjs](https://github.com/langchain-ai/langchainjs) | MIT | Runtime or framework source. Use nested graph, model, tool and agent events as producer fixtures. |
| [langgraph](https://github.com/langchain-ai/langgraph) | MIT | Runtime or framework source. Use nested graph, model, tool and agent events as producer fixtures. |
| [langgraph-management-tools](https://github.com/langchain-ai/langgraph-management-tools) | unclassified | Operational thread and deployment management; distinguish runtime state from observed traces. |
| [langgraphjs](https://github.com/langchain-ai/langgraphjs) | MIT | Runtime or framework source. Use nested graph, model, tool and agent events as producer fixtures. |
| [langserve](https://github.com/langchain-ai/langserve) | unclassified, archived | Runtime protocol or agent deployment. Auxiliary source of producer payloads, outside the trace store. |
| [langsmith-agent-lifecycle-workshop](https://github.com/langchain-ai/langsmith-agent-lifecycle-workshop) | Apache-2.0 | Course, cookbook or workshop. Use selected trace-to-evaluation examples as product scenarios. |
| [langsmith-claude-code-plugins](https://github.com/langchain-ai/langsmith-claude-code-plugins) | MIT | Coding-agent hooks. Test turns, tools, interruptions and agent-specific parent/subagent behavior. |
| [langsmith-cli](https://github.com/langchain-ai/langsmith-cli) | MIT | Current CLI for trace query, stats and operations. Compatibility and benchmark client. |
| [langsmith-codex-plugins](https://github.com/langchain-ai/langsmith-codex-plugins) | MIT | Coding-agent hooks. Test turns, tools, interruptions and agent-specific parent/subagent behavior. |
| [langsmith-collector-proxy](https://github.com/langchain-ai/langsmith-collector-proxy) | Apache-2.0, archived | Archived Go OTLP/HTTP translation and batching proxy. Intake reference and ACK-boundary counterexample. |
| [langsmith-cookbook](https://github.com/langchain-ai/langsmith-cookbook) | unclassified, archived | Course, cookbook or workshop. Use selected trace-to-evaluation examples as product scenarios. |
| [langsmith-cursor-plugins](https://github.com/langchain-ai/langsmith-cursor-plugins) | unclassified | Coding-agent hooks. Test turns, tools, interruptions and agent-specific parent/subagent behavior. |
| [langsmith-data-migration-tool](https://github.com/langchain-ai/langsmith-data-migration-tool) | MIT | Cross-instance migration including scoped historical traces, attachments, projects and evaluations. |
| [langsmith-docs](https://github.com/langchain-ai/langsmith-docs) | MIT | Deprecated documentation repository. Prefer the current docs repository and OpenAPI. |
| [langsmith-fetch](https://github.com/langchain-ai/langsmith-fetch) | unclassified, archived | Deprecated trace/thread retrieval CLI. Legacy consumer cases. |
| [langsmith-go](https://github.com/langchain-ai/langsmith-go) | MIT | Producer SDK and v2 API client. Derive cross-language write, propagation, query and pagination fixtures. |
| [langsmith-java](https://github.com/langchain-ai/langsmith-java) | MIT | Producer SDK and v2 API client. Derive cross-language write, propagation, query and pagination fixtures. |
| [langsmith-javascript](https://github.com/langchain-ai/langsmith-javascript) | MIT | Producer SDK and v2 API client. Derive cross-language write, propagation, query and pagination fixtures. |
| [langsmith-mcp-server](https://github.com/langchain-ai/langsmith-mcp-server) | MIT, archived | Archived tool surface for history, traces, experiments and usage. Permission-scoped agent query examples. |
| [langsmith-migrations](https://github.com/langchain-ai/langsmith-migrations) | unclassified | Provider-specific trace/dataset import. Probe ID, timestamp and span mapping. |
| [langsmith-model-server](https://github.com/langchain-ai/langsmith-model-server) | MIT, archived | Archived custom playground model-server template. Peripheral provider boundary. |
| [langsmith-opencode](https://github.com/langchain-ai/langsmith-opencode) | unclassified | Additional coding-agent producer. Verify session and model/tool-call mapping, token counts and nested agents where emitted. |
| [langsmith-pi-extension](https://github.com/langchain-ai/langsmith-pi-extension) | MIT | Additional coding-agent producer. Verify session and model/tool-call mapping, token counts and nested agents where emitted. |
| [langsmith-pii-removal](https://github.com/langchain-ai/langsmith-pii-removal) | unclassified | Privacy examples. Include pre-ingest policy coverage across body, metadata and search. |
| [langsmith-plugins-base](https://github.com/langchain-ai/langsmith-plugins-base) | MIT | Shared hook capture, local spool and background upload. Test producer crash/retry boundaries. |
| [langsmith-python](https://github.com/langchain-ai/langsmith-python) | MIT | Producer SDK and v2 API client. Derive cross-language write, propagation, query and pagination fixtures. |
| [langsmith-resource-migrations](https://github.com/langchain-ai/langsmith-resource-migrations) | unclassified, archived | Deprecated resource migration predecessor. Historical compatibility only. |
| [langsmith-sdk](https://github.com/langchain-ai/langsmith-sdk) | MIT, archived | Archived combined SDK. Use the split current SDKs for conformance. |
| [langsmith-sdk-christopher](https://github.com/langchain-ai/langsmith-sdk-christopher) | MIT, archived, fork | Archived historical SDK fork. No independent service dependency. |
| [langsmith-self-hosted-reference-aws](https://github.com/langchain-ai/langsmith-self-hosted-reference-aws) | Apache-2.0, archived | Archived self-host reference or operator exercises. Use the current Helm/Terraform for comparator deployment. |
| [langsmith-self-hosted-workshops](https://github.com/langchain-ai/langsmith-self-hosted-workshops) | unclassified, archived | Archived self-host reference or operator exercises. Use the current Helm/Terraform for comparator deployment. |
| [langsmith-skills](https://github.com/langchain-ai/langsmith-skills) | MIT | Agent-facing tracing, query and evaluation workflows. Test operator tasks. |
| [langsmith-starter-kit](https://github.com/langchain-ai/langsmith-starter-kit) | unclassified | Seed datasets, evaluators, queues, experiments and sample traces. Test the investigator workflow. |
| [langsmith-trace-scripts](https://github.com/langchain-ai/langsmith-trace-scripts) | MIT | Trace extraction, scrubbing and re-upload. Exercise portable evidence and redaction. |
| [lca-engine](https://github.com/langchain-ai/lca-engine) | unclassified | Investigation, monitoring and evaluation scenarios for end-to-end acceptance. |
| [lca-langsmith-essentials](https://github.com/langchain-ai/lca-langsmith-essentials) | unclassified | Course, cookbook or workshop. Use selected trace-to-evaluation examples as product scenarios. |
| [lca-production-monitoring](https://github.com/langchain-ai/lca-production-monitoring) | MIT | Investigation, monitoring and evaluation scenarios for end-to-end acceptance. |
| [managed-deepagents](https://github.com/langchain-ai/managed-deepagents) | unclassified | Runtime protocol or agent deployment. Auxiliary source of producer payloads, outside the trace store. |
| [modular-workshops](https://github.com/langchain-ai/modular-workshops) | unclassified | Investigation, monitoring and evaluation scenarios for end-to-end acceptance. |
| [openevals](https://github.com/langchain-ai/openevals) | MIT | Trajectory or application evaluators. Use deterministic and judged examples as separate oracles. |
| [pipecat-langgraph-example](https://github.com/langchain-ai/pipecat-langgraph-example) | unclassified | Streaming voice workload. Exercise message order, audio attachment coverage and latency definitions. |
| [rust-sketches-ddsketch](https://github.com/langchain-ai/rust-sketches-ddsketch) | Apache-2.0, fork | Statistical sketch candidate. Quantify error, mergeability and behavior under retractions. |
| [sdk-load-test](https://github.com/langchain-ai/sdk-load-test) | unclassified | Trace/evaluation traffic generator. Extend with server-side durability and query visibility. |
| [smith-utils](https://github.com/langchain-ai/smith-utils) | unclassified | Development cluster provisioning scripts. Source of integration scenarios. |
| [smithtune](https://github.com/langchain-ai/smithtune) | MIT | Post-training consumer. Validate trajectory extraction, per-call tools, supervision and recorded replay. |
| [terraform](https://github.com/langchain-ai/terraform) | Apache-2.0 | Self-host control, SmithDB integration and infrastructure sizing. Test deployment and read cutover with an authorized comparator. |
| [terraform-provider-langsmith](https://github.com/langchain-ai/terraform-provider-langsmith) | Apache-2.0 | LangSmith resource configuration via Terraform. Exercise configuration portability independently of data storage. |
| [the-judge](https://github.com/langchain-ai/the-judge) | unclassified, archived | Evaluation scripts, benchmarks or examples. Candidate quality fixtures with an explicit source and score version. |
| [tracing-claude-code](https://github.com/langchain-ai/tracing-claude-code) | unclassified, archived | Historical agent tracing integration. Retain legacy import examples and compare with current hook plugins. |
| [voice-agents-tracing](https://github.com/langchain-ai/voice-agents-tracing) | unclassified, archived | Streaming voice workload. Exercise message order, audio attachment coverage and latency definitions. |
| [voice-demo](https://github.com/langchain-ai/voice-demo) | unclassified | Streaming voice workload. Exercise message order, audio attachment coverage and latency definitions. |
| [vortex](https://github.com/langchain-ai/vortex) | Apache-2.0, fork | LangChain documents Vortex in SmithDB and its custom index layouts. Evaluate the upstream writer and DataFusion provider for the optional dataset export profile in Part II §7.1. [SmithDB index design](https://www.langchain.com/blog/full-text-search-in-smithdb-designing-an-inverted-index-for-object-storage) |

### 3. Remaining organization repositories

The remaining entries are listed once each so the screen can be reproduced. A LangSmith mention can be an example, dependency, badge or deployment instruction. These labels report the evidence used to triage that repository. They do not assert that every internal source file was inspected.

**LangSmith mention in README or description (98)**

- [.github](https://github.com/langchain-ai/.github), [agent-chat-ui](https://github.com/langchain-ai/agent-chat-ui), [agent-inbox](https://github.com/langchain-ai/agent-inbox), [agent-inbox-langgraph-example](https://github.com/langchain-ai/agent-inbox-langgraph-example), [agent-inbox-langgraphjs-example](https://github.com/langchain-ai/agent-inbox-langgraphjs-example), [agents-from-scratch](https://github.com/langchain-ai/agents-from-scratch), [agents-from-scratch-ts](https://github.com/langchain-ai/agents-from-scratch-ts), [ambient-agent-101](https://github.com/langchain-ai/ambient-agent-101).
- [anthropic-interleaved-thinking-demo](https://github.com/langchain-ai/anthropic-interleaved-thinking-demo), [async-deep-agents](https://github.com/langchain-ai/async-deep-agents), [async-subagents-template](https://github.com/langchain-ai/async-subagents-template), [chat-langchain](https://github.com/langchain-ai/chat-langchain), [cisco-agents-workshop](https://github.com/langchain-ai/cisco-agents-workshop), [cloud-run-auth-proxy](https://github.com/langchain-ai/cloud-run-auth-proxy), [company-researcher](https://github.com/langchain-ai/company-researcher), [content-writer](https://github.com/langchain-ai/content-writer).
- [control-plane-api-demo](https://github.com/langchain-ai/control-plane-api-demo), [create-agent-chat-app](https://github.com/langchain-ai/create-agent-chat-app), [custom-auth](https://github.com/langchain-ai/custom-auth), [daily-brew](https://github.com/langchain-ai/daily-brew), [data-enrichment](https://github.com/langchain-ai/data-enrichment), [data-enrichment-js](https://github.com/langchain-ai/data-enrichment-js), [deep-agent-template](https://github.com/langchain-ai/deep-agent-template), [deep-agent-template-js](https://github.com/langchain-ai/deep-agent-template-js).
- [deep-agents-from-scratch](https://github.com/langchain-ai/deep-agents-from-scratch), [deep-agents-ui](https://github.com/langchain-ai/deep-agents-ui), [deep_research_from_scratch](https://github.com/langchain-ai/deep_research_from_scratch), [deployment-cookbook](https://github.com/langchain-ai/deployment-cookbook), [design-agent](https://github.com/langchain-ai/design-agent), [executive-ai-assistant](https://github.com/langchain-ai/executive-ai-assistant), [fullstack-chat-client](https://github.com/langchain-ai/fullstack-chat-client), [fullstack-chat-server](https://github.com/langchain-ai/fullstack-chat-server).
- [generic-researcher](https://github.com/langchain-ai/generic-researcher), [homebrew-tap](https://github.com/langchain-ai/homebrew-tap), [lang-memgpt](https://github.com/langchain-ai/lang-memgpt), [langchain-academy](https://github.com/langchain-ai/langchain-academy), [langchain-aws](https://github.com/langchain-ai/langchain-aws), [langchain-google](https://github.com/langchain-ai/langchain-google), [langchain-nextjs-template](https://github.com/langchain-ai/langchain-nextjs-template), [langchain-nvidia](https://github.com/langchain-ai/langchain-nvidia).
- [langchain-postgres](https://github.com/langchain-ai/langchain-postgres), [langchain-skills](https://github.com/langchain-ai/langchain-skills), [langchain-snowflake](https://github.com/langchain-ai/langchain-snowflake), [langchain-teacher](https://github.com/langchain-ai/langchain-teacher), [langgraph-101](https://github.com/langchain-ai/langgraph-101), [langgraph-101-ts](https://github.com/langchain-ai/langgraph-101-ts), [langgraph-memory](https://github.com/langchain-ai/langgraph-memory), [langgraph-supervisor-py](https://github.com/langchain-ai/langgraph-supervisor-py).
- [langgraph-swarm-py](https://github.com/langchain-ai/langgraph-swarm-py), [langgraphjs-gen-ui-examples](https://github.com/langchain-ai/langgraphjs-gen-ui-examples), [langgraphjs-studio-starter](https://github.com/langchain-ai/langgraphjs-studio-starter), [langmem](https://github.com/langchain-ai/langmem), [lca-deployment](https://github.com/langchain-ai/lca-deployment), [lca-lc-foundations](https://github.com/langchain-ai/lca-lc-foundations), [lca-managed-agents](https://github.com/langchain-ai/lca-managed-agents), [lca-reliable-agents](https://github.com/langchain-ai/lca-reliable-agents).
- [lca-skills](https://github.com/langchain-ai/lca-skills), [lcel-teacher](https://github.com/langchain-ai/lcel-teacher), [learning-langchain](https://github.com/langchain-ai/learning-langchain), [llmanager](https://github.com/langchain-ai/llmanager), [local-deep-researcher](https://github.com/langchain-ai/local-deep-researcher), [memory-agent](https://github.com/langchain-ai/memory-agent), [memory-agent-functional-api](https://github.com/langchain-ai/memory-agent-functional-api), [memory-template](https://github.com/langchain-ai/memory-template).
- [multi-modal-researcher](https://github.com/langchain-ai/multi-modal-researcher), [neo4j-semantic-layer](https://github.com/langchain-ai/neo4j-semantic-layer), [new-langgraph-project](https://github.com/langchain-ai/new-langgraph-project), [new-langgraphjs-project](https://github.com/langchain-ai/new-langgraphjs-project), [open-agent-platform](https://github.com/langchain-ai/open-agent-platform), [open-canvas](https://github.com/langchain-ai/open-canvas), [open-swe](https://github.com/langchain-ai/open-swe), [opengpts](https://github.com/langchain-ai/opengpts).
- [openshell-deepagent](https://github.com/langchain-ai/openshell-deepagent), [openwiki](https://github.com/langchain-ai/openwiki), [open_deep_research](https://github.com/langchain-ai/open_deep_research), [paid-media-agent](https://github.com/langchain-ai/paid-media-agent), [people-researcher](https://github.com/langchain-ai/people-researcher), [pinecone-serverless](https://github.com/langchain-ai/pinecone-serverless), [rag-research-agent-template](https://github.com/langchain-ai/rag-research-agent-template), [rag-research-agent-template-js](https://github.com/langchain-ai/rag-research-agent-template-js).
- [react-agent](https://github.com/langchain-ai/react-agent), [react-agent-js](https://github.com/langchain-ai/react-agent-js), [recipe-chatbot](https://github.com/langchain-ai/recipe-chatbot), [reddit-radar](https://github.com/langchain-ai/reddit-radar), [reply_gAI](https://github.com/langchain-ai/reply_gAI), [retrieval-agent-template](https://github.com/langchain-ai/retrieval-agent-template), [retrieval-agent-template-js](https://github.com/langchain-ai/retrieval-agent-template-js), [simple-agent-template](https://github.com/langchain-ai/simple-agent-template).
- [skills-benchmarks](https://github.com/langchain-ai/skills-benchmarks), [social-media-agent](https://github.com/langchain-ai/social-media-agent), [sql-support-bot-starter](https://github.com/langchain-ai/sql-support-bot-starter), [story-writing](https://github.com/langchain-ai/story-writing), [streaming-cookbook](https://github.com/langchain-ai/streaming-cookbook), [streamlit-agent](https://github.com/langchain-ai/streamlit-agent), [task_mAIstro](https://github.com/langchain-ai/task_mAIstro), [text-to-sql-agent](https://github.com/langchain-ai/text-to-sql-agent).
- [tweet-critic](https://github.com/langchain-ai/tweet-critic), [weblangchain](https://github.com/langchain-ai/weblangchain).

**No direct tracing or LangSmith match in those materials (86)**

- [agent-auth-payments](https://github.com/langchain-ai/agent-auth-payments), [applied-ai-take-home-database](https://github.com/langchain-ai/applied-ai-take-home-database), [cartography](https://github.com/langchain-ai/cartography), [context_engineering](https://github.com/langchain-ai/context_engineering), [deepagents-quickstarts](https://github.com/langchain-ai/deepagents-quickstarts), [example-tool-server](https://github.com/langchain-ai/example-tool-server), [gen-ui-workflow](https://github.com/langchain-ai/gen-ui-workflow), [h2](https://github.com/langchain-ai/h2).
- [how_to_fix_your_context](https://github.com/langchain-ai/how_to_fix_your_context), [httpcore](https://github.com/langchain-ai/httpcore), [integration-repo-template](https://github.com/langchain-ai/integration-repo-template), [js-langgraph-monorepo-example](https://github.com/langchain-ai/js-langgraph-monorepo-example), [juicefs](https://github.com/langchain-ai/juicefs), [kork](https://github.com/langchain-ai/kork), [langchain-ai21](https://github.com/langchain-ai/langchain-ai21), [langchain-aiplugin](https://github.com/langchain-ai/langchain-aiplugin).
- [langchain-api-docs-html](https://github.com/langchain-ai/langchain-api-docs-html), [langchain-cerebras](https://github.com/langchain-ai/langchain-cerebras), [langchain-cohere](https://github.com/langchain-ai/langchain-cohere), [LangChain-Commercial-Marketplace-Meters-Accelerator](https://github.com/langchain-ai/LangChain-Commercial-Marketplace-Meters-Accelerator), [langchain-community](https://github.com/langchain-ai/langchain-community), [langchain-datastax](https://github.com/langchain-ai/langchain-datastax), [langchain-elastic](https://github.com/langchain-ai/langchain-elastic), [langchain-experimental](https://github.com/langchain-ai/langchain-experimental).
- [langchain-extract](https://github.com/langchain-ai/langchain-extract), [langchain-ibm](https://github.com/langchain-ai/langchain-ibm), [langchain-integration-template](https://github.com/langchain-ai/langchain-integration-template), [langchain-litellm](https://github.com/langchain-ai/langchain-litellm), [langchain-llama-stack](https://github.com/langchain-ai/langchain-llama-stack), [langchain-meta](https://github.com/langchain-ai/langchain-meta), [langchain-milvus](https://github.com/langchain-ai/langchain-milvus), [langchain-mongodb](https://github.com/langchain-ai/langchain-mongodb).
- [langchain-neo4j](https://github.com/langchain-ai/langchain-neo4j), [langchain-pinecone](https://github.com/langchain-ai/langchain-pinecone), [langchain-redis](https://github.com/langchain-ai/langchain-redis), [langchain-sandbox](https://github.com/langchain-ai/langchain-sandbox), [langchain-sema4](https://github.com/langchain-ai/langchain-sema4), [langchain-together](https://github.com/langchain-ai/langchain-together), [langchain-unstructured](https://github.com/langchain-ai/langchain-unstructured), [langchain-upstage](https://github.com/langchain-ai/langchain-upstage).
- [langchain-weaviate](https://github.com/langchain-ai/langchain-weaviate), [langchainjs-community](https://github.com/langchain-ai/langchainjs-community), [langchainjs-mcp-adapters](https://github.com/langchain-ai/langchainjs-mcp-adapters), [langconnect](https://github.com/langchain-ai/langconnect), [langgraph-bigtool](https://github.com/langchain-ai/langgraph-bigtool), [langgraph-builder](https://github.com/langchain-ai/langgraph-builder), [langgraph-codeact](https://github.com/langchain-ai/langgraph-codeact), [langgraph-cua-py](https://github.com/langchain-ai/langgraph-cua-py).
- [langgraph-example](https://github.com/langchain-ai/langgraph-example), [langgraph-example-monorepo](https://github.com/langchain-ai/langgraph-example-monorepo), [langgraph-example-pyproject](https://github.com/langchain-ai/langgraph-example-pyproject), [langgraph-fullstack-python](https://github.com/langchain-ai/langgraph-fullstack-python), [langgraph-gen-py](https://github.com/langchain-ai/langgraph-gen-py), [langgraph-guardrails-example](https://github.com/langchain-ai/langgraph-guardrails-example), [langgraph-messaging-integrations](https://github.com/langchain-ai/langgraph-messaging-integrations), [langgraph-reflection](https://github.com/langchain-ai/langgraph-reflection).
- [langgraph-supervisor-js](https://github.com/langchain-ai/langgraph-supervisor-js), [langgraph-tutorials](https://github.com/langchain-ai/langgraph-tutorials), [langgraphjs-api](https://github.com/langchain-ai/langgraphjs-api), [lca-deepagents](https://github.com/langchain-ai/lca-deepagents), [lca-langchainV1-essentials](https://github.com/langchain-ai/lca-langchainV1-essentials), [lca-langgraph-essentials](https://github.com/langchain-ai/lca-langgraph-essentials), [lca-tutors](https://github.com/langchain-ai/lca-tutors), [lca_dcode](https://github.com/langchain-ai/lca_dcode).
- [long_term_memory_course](https://github.com/langchain-ai/long_term_memory_course), [macaw-design-system](https://github.com/langchain-ai/macaw-design-system), [markdown-exec](https://github.com/langchain-ai/markdown-exec), [mcp-agent](https://github.com/langchain-ai/mcp-agent), [mcpdoc](https://github.com/langchain-ai/mcpdoc), [memory-agent-js](https://github.com/langchain-ai/memory-agent-js), [net-mocks](https://github.com/langchain-ai/net-mocks), [oap-agent-supervisor](https://github.com/langchain-ai/oap-agent-supervisor).
- [oap-langgraph-tools-agent](https://github.com/langchain-ai/oap-langgraph-tools-agent), [openwork](https://github.com/langchain-ai/openwork), [pylon_data_extractor](https://github.com/langchain-ai/pylon_data_extractor), [python-langraph-monorepo-example](https://github.com/langchain-ai/python-langraph-monorepo-example), [quickjs-rs](https://github.com/langchain-ai/quickjs-rs), [rag-from-scratch](https://github.com/langchain-ai/rag-from-scratch), [react-agent-tool-server](https://github.com/langchain-ai/react-agent-tool-server), [react-voice-agent](https://github.com/langchain-ai/react-voice-agent).
- [robo-blogger](https://github.com/langchain-ai/robo-blogger), [sql-support-bot](https://github.com/langchain-ai/sql-support-bot), [staged-recipes](https://github.com/langchain-ai/staged-recipes), [text-split-explorer](https://github.com/langchain-ai/text-split-explorer), [voice-sandwich-demo](https://github.com/langchain-ai/voice-sandwich-demo), [web-explorer](https://github.com/langchain-ai/web-explorer).

**Tree-only screening (6)**

- [deepagents-sandbox-demo](https://github.com/langchain-ai/deepagents-sandbox-demo), [langchainjs-weaviate](https://github.com/langchain-ai/langchainjs-weaviate), [langgraph-demo](https://github.com/langchain-ai/langgraph-demo), [multimodal-graph](https://github.com/langchain-ai/multimodal-graph), [stateful-deepagents](https://github.com/langchain-ai/stateful-deepagents), [workshops](https://github.com/langchain-ai/workshops).

**General telemetry or tracing mention (4)**

- [langchain-azure](https://github.com/langchain-ai/langchain-azure), [langchain-azure-js](https://github.com/langchain-ai/langchain-azure-js), [langchain-browserbase](https://github.com/langchain-ai/langchain-browserbase), [langchain-mcp-adapters](https://github.com/langchain-ai/langchain-mcp-adapters).

The full roster contains 76 individually mapped repositories and 194 additional screened entries. Seven repositories with file-tree-only evidence were [claude-code-evals](https://github.com/langchain-ai/claude-code-evals), [deepagents-sandbox-demo](https://github.com/langchain-ai/deepagents-sandbox-demo), [langchainjs-weaviate](https://github.com/langchain-ai/langchainjs-weaviate), [langgraph-demo](https://github.com/langchain-ai/langgraph-demo), [multimodal-graph](https://github.com/langchain-ai/multimodal-graph), [stateful-deepagents](https://github.com/langchain-ai/stateful-deepagents), [workshops](https://github.com/langchain-ai/workshops).

### 4. Audit evidence and reproduction

**Recovered on 20 November 2026.** The companion [Agent_Trajectory_Audit_Evidence_v0.7.zip](https://chatgpt.com/library?file_id=libfile_fde3_f-20b40daea0608191b5d1cbd402aa1391_805d9f63ea4c819182d6c0dd070c1cda&account_id=personal) preserves the exact Part VI Markdown from v0.6, a machine-readable roster with its recorded dispositions, six commit-pinned source links and a manifest with SHA-256 hashes. Its ZIP SHA-256 is `c0ae1fa942cb17ce352bc6ef5e162095b3ac6a4f733fbe268369781ba46e60a6`. Recounting the roster gives **270 distinct repositories**, consisting of 76 individually dispositioned and 194 additionally screened repositories. The original inventory timestamp, paginated API response bodies, README/tree bytes and historical OpenAPI bytes were unavailable for this revision. The 263 README inspections, 60 tree inspections and 426 OpenAPI paths remain attributed to v0.6. The manifest distinguishes recovered records from reported totals.

**P0 evidence capture.** The audit owner writes each new snapshot under a versioned, write-once object prefix `audit/langchain-ai/<UTC-capture-id>/`. Retain the capture start/end time, endpoint and parameters, commands and tool revision, original paginated responses and headers for pagination/retry, repository ID, owner/name, archived/fork status, default branch and resolved commit, README path/bytes/digest, selected recursive tree responses or subtree pages, source paths/commits, failures and disposition rationale. Capture OpenAPI bytes, retrieval URL/time, digest and counted operations/path templates separately. Content-addressed blobs may be shared across snapshots. Exclude credentials and transient authorization headers.

Publish `manifest.json` last. Record its object version, immutable retrieval URI and digest in the next edition of this appendix. Each finding maps to a repository/commit or OpenAPI pointer and evidence digest. The verifier checks all file hashes, pagination completeness, unique repo IDs, missing reads, tree truncation and path counts from the archived bytes. A later crawl receives its own date and provenance. Until raw evidence is archived, a rerun can verify the recovered roster and pinned references only.
