# Agent trajectory framework — competitor and benchmark comparison v0.12

**Architecture, storage, query, governance and learning evidence review · 22 November 2026**

This comparison evaluates the framework v0.12 contract reviewed on 22 November 2026. This document closes the standalone competitive-analysis finding without changing the framework's sealed-first CORE architecture. Edition v0.12 re-checks the source register, corrects four statements, repairs the backlog's phase labels and adds evidence published during 2026; §12 lists every change from v0.11. [Contract used for comparison](#3-the-v012-reference-contract-used-for-comparison) · [Review history in framework v0.13](Agent_Trajectory_Framework_v0.13.md#v012-review-baseline)

## 1. Executive decision

**Retain the v0.12 architecture.** Use replayable durable admission, HA PostgreSQL release metadata, versioned Lance canonical tables, sealed/materialized committed reads, DataFusion/Flight SQL and the native Rust bounded worker. Keep MemWAL, live active-tier reads, Arroyo, Ballista, ClickHouse, GaussDB(DWS), Vortex serving and managed LanceDB behind their own qualification gates.

None of the reviewed public materials justifies replacing that architecture outright. The systems solve overlapping but different problems:

| System | Primary role in this comparison | Decision for v0.12 |
|---|---|---|
| LangSmith / SmithDB | Commercial agent-observability product and Rust object-storage query engine | Benchmark product workflows and paired cost/performance, including the now-documented self-hosted SmithDB option. Test progressive newest-first Top-K, late materialization and object-aware postings. Do not assume its service measurements transfer to this workload. |
| Braintrust / Brainstore / Tantivy | Commercial observability platform with object-backed trace segments and real-time read merging | Study trace colocation, WAL-plus-segment merging, reader roles, Tantivy-derived indexing, asynchronous index reads and shingled Bloom filters. Run a sidecar/index experiment only against exact-result and economic gates. |
| Langfuse | Self-hostable observability application using PostgreSQL, ClickHouse, Redis/Valkey and blob storage; owned by ClickHouse since January 2026 | Adopt its clear separation of transactional, analytical, queue and large-object responsibilities as an integration reference. ClickHouse remains a conditional derived accelerator, not the canonical release authority. |
| Phoenix OSS | Self-contained OpenTelemetry/OpenInference tracing and evaluation application | Support interoperability fixtures and a developer/small-deployment comparator. Do not attribute Arize AX's ADB architecture to Phoenix OSS. Review its ELv2 terms for the intended distribution/model. |
| Arize AX | Commercial managed or self-hosted observability platform with proprietary ADB | Treat as a separate managed/self-hosted comparator and possible external analytical service. Require exact-cut, export, deletion, recovery and economic evidence before any accelerator role. |
| Amazon Bedrock AgentCore | Managed agent platform whose observability telemetry is stored in CloudWatch | Integrate through OpenTelemetry-compatible telemetry and CloudWatch export paths. Do not treat it as an open, versioned canonical trajectory database. |
| AgentLogsBench | Storage/query benchmark over agent observation rows | Use as a baseline workload, then extend for concurrency, distributed execution, cold cache, late repair, compaction, governance and PB-scale tests. |
| TRAIL | Annotated diagnostic-error benchmark | Reserve for held-out diagnostic-model/export quality evaluation. Never use it as a storage-performance benchmark. |
| Harbor ATIF | Versioned JSON trajectory interchange and validation specification | Implement version-pinned import/export adapters over authoritative releases. Do not use ATIF as the physical database, replay journal or release protocol. |
| OpenObserve, GreptimeDB, Pydantic Logfire | Adjacent Rust observability engines on object storage, screened in v0.12 | Record OpenObserve and GreptimeDB results from the framework's own P0S trace-query trial under this contract. Study Logfire's engine as the closest architectural analogue; it is not a reviewed comparator. |

The defensible comparison is therefore **contract plus matched measurement**, not a feature-count victory. v0.12's exact cuts, repair arbitration, privacy lineage and reproducibility properties are design requirements until their own gates pass; competitor capabilities marked “not established” are likewise not proven absent merely because public documentation was silent.

## 2. Evidence scope and reading rules

### 2.1 What was reviewed

The review used primary engineering blogs, product/self-hosting documentation, repositories, the TRAIL paper/dataset and the Harbor ATIF specification available on **22 November 2026**. Links appear beside the claims they support. It did not run the commercial services, inspect private source, reproduce vendor benchmarks or verify every deployment-specific feature.

Particularly important boundaries are:

- LangSmith the product and SmithDB the storage/query engine are related but not interchangeable evidence sources.
- Braintrust's product control/data planes and Brainstore's physical read/write path are described separately.
- Phoenix OSS and Arize AX are separate products with separate storage documentation.
- AgentCore is an AWS managed platform integration; CloudWatch behavior, retention, export and pricing must be evaluated as AWS service configuration, not inferred from an OTLP logo.
- AgentLogsBench's current repository protocol takes precedence over older blogs where run counts or cache presentation differ.
- TRAIL's reported model results are historical paper results, not a current model leaderboard.
- ATIF's schema version must be pinned by an adapter; “ATIF compatible” without a version is not a reproducibility claim.
- The v0.12 re-check used web search and page retrieval on 22 November 2026. A page that could not be retrieved keeps its earlier statement and is marked *not re-verified* in §11.
- A documentation page or a public container image establishes availability. It does not establish a licence or an entitlement.

### 2.2 Capability labels

| Label | Meaning |
|---|---|
| **Documented** | The cited primary evidence explicitly documents the capability for that product or component. It is not independent performance validation. |
| **External / managed** | The capability depends on another product, cloud service or customer-operated component rather than the named storage engine alone. |
| **Partial / different** | There is a related capability, but its semantics differ from the v0.12 contract or cover only part of it. |
| **Not established** | The reviewed public evidence did not establish the exact property. This is an evidence boundary, not a claim that the vendor has no implementation. |
| **Design target** | v0.12 specifies the property, but implementation and measurement remain release-gate work. |

### 2.3 Comparison perimeter

A matched trial must fix at least:

1. product edition, deployment model, region and software versions;
2. logical corpus, payload/blob mix, tenant/policy population and retention;
3. ingestion acknowledgement boundary and durability;
4. read projection, search semantics, ordering and result completeness;
5. cache state, concurrency, background compaction and continuous jobs;
6. correction, deletion and recovery behavior;
7. infrastructure, license/support, staffing, requests, egress and exit costs.

Vendor-reported latencies, throughput, freshness, petabyte scale or sub-second response are labeled vendor-reported unless independently reproduced. No such number is a v0.12 measured result.

The paired trial defines the sampling plan, four primary P95 comparisons, confidence bounds and cost criteria. [Paired benchmark protocol in the reviewed framework](https://github.com/imhy/agent-trace/blob/80eaae7f99ba9f618319a86e23f18e52f4a8cd20/doc/Agent_Trajectory_Framework_v0.13.md#2-definition-of-better-than-langsmith)

## 3. The v0.12 reference contract used for comparison

The comparison tests each system against the following framework properties rather than against a generic “stores traces” checklist.

| Area | v0.12 contract |
|---|---|
| Durable evidence | Raw capture remains independently replayable from normalization, indexing and stream processing. Receipts, logical events, conflicts, revisions, attempts and causal edges remain distinct. |
| Canonical versions | Immutable releases bind exact table versions, source intervals, dependencies, schemas, transformations, blobs and policy state. |
| Committed reads | CORE reads sealed/materialized releases. Optional live reads prove registered receipt membership and dependency coverage before revision folding, Top-K, witnesses, aggregation, snippets or pagination. |
| Freshness tiers | F0 sealed baseline, F1 fresh seal and F2 `LIVE_MEMWAL` are qualified and advertised separately. Competitive freshness figures apply to F2 or to a demonstrated F1. |
| Multi-domain reads | `ReceiptCutSet/v1` composes immutable per-domain cuts with exact operand coverage, all domain vectors in result metadata and fail-closed revocation/proof handling. It does not claim a globally serializable instant. |
| Continuous SQL | The native Rust worker owns the initial committed subset. Early/updating committed values carry exact input cuts; `PRELIMINARY_STREAM` remains non-authoritative. |
| Late correction | Per-key FAST/REPAIR ownership, repair epochs, fenced publication, authoritative forwarding and verified handback prevent stale-fast overwrite and omitted post-repair events. |
| Atomic movement | Old-key retraction, new-key insertion, arbitration/state/output roots, applied changes, coverage and dependencies close in one serializable release domain per output relation. Invalidations addressed to another relation travel through a durable outbox, and the downstream relation cannot advertise coverage until it has applied them. |
| Historical SQL | Governed batch SQL supports pinned snapshots, approved joins/aggregates and explicit capability/resource failures. Distributed execution is independently gated. |
| Search and JSON | Strict JSON validity states, exact residual evaluation, path/leaf boundaries and authorized candidate coverage prevent index-induced semantic changes. |
| Schema evolution | Stable field identities and a versioned migration protocol cover tables, streaming state, indexes, replicas, snapshots and training consumers. |
| Learning | Immutable, authorized releases produce reproducible SFT/RL/evaluation/diagnostic exports; revocation and privacy erasure govern subsequent access and derived artifacts. |
| Governance and scale | Tenant/project isolation, purpose/field/path/blob controls, legal hold, deletion, backup/DR, a measured 1 PB gate and a calibrated or measured 5 PB expansion path are explicit requirements. |

These are deliberately stronger than “append spans, run SQL and draw a trace tree.” They also explain why a storage format, benchmark or interchange specification cannot by itself replace the framework.

## 4. Product and engine analysis

### 4.1 LangSmith and SmithDB

#### Documented architecture

LangChain's 13 May 2026 article describes SmithDB as a Rust system using DataFusion and Vortex, with object storage, a small PostgreSQL metastore, stateless ingestion, query and compaction services and a lightweight cluster manager. Its engineering material describes an object-backed LSM design, time-tiered compaction, late materialization and progressive newest-first Top-K execution. Those choices target interactive trace/tree reads and search without a stateful database node owning a fixed local shard. [Introducing SmithDB](https://www.langchain.com/blog/introducing-smithdb)

SmithDB's full-text design is particularly relevant to object storage. LangChain explains that it did **not** adopt Tantivy directly because Tantivy's mmap/local-random-I/O assumptions differ from object storage, while SmithDB needed integration with DataFusion/Vortex scans and document IDs aligned with Vortex row positions. Its follow-up describes range coalescing, bounded postings work and object-store GET optimization. [Inverted-index design](https://www.langchain.com/blog/full-text-search-in-smithdb-designing-an-inverted-index-for-object-storage) · [Index construction and querying](https://www.langchain.com/blog/full-text-search-in-smithdb-constructing-and-querying-our-inverted-index-pt-2)

Two facts are new since the v0.11 review. First, LangChain now documents SmithDB as an opt-in datastore for self-hosted LangSmith on Kubernetes: LangSmith 0.16 on AWS EKS and GCP GKE and 0.17 on Azure AKS, with a dedicated PostgreSQL metastore, object storage, per-pod cache volumes and separate ingestion, query, compaction and cluster-manager services. A new 0.17 installation can run without ClickHouse. A `langchain/smithdb` image is listed on Docker Hub; its licence terms were not reviewed. Second, the two index articles of 10 and 25 June 2026 publish concrete limits. Postings are bounded at 32 MB and raw term bytes at 64 MB per row group. Reads are coalesced across gaps of up to 1 MB into windows of at most 16 MB. Terms are lowercased, stripped of stop words and capped at 256 characters. Per-batch index files are written to the ingestion node's local SSD before promotion to object storage, and segments without an index for the queried column fall back to a column scan. [Self-hosted SmithDB](https://docs.langchain.com/langsmith/self-host-smithdb) · [Docker Hub listing](https://hub.docker.com/r/langchain/smithdb)

The framework's Part III query inventory separately covers point reads, trace membership, filtered/ordered pages, tree predicates, JSON/path queries, text, threads, aggregates, experiments, shared reads, user activity, monitoring and investigation workflows. Public API behavior must not be assumed to reveal a private physical plan.

#### Strengths relevant to v0.12

- **Object-first execution:** stateless services and immutable object data fit the same failure and scaling direction as Lance releases.
- **Progressive ordered reads:** conservative bounds and late fetch can reduce first-page latency and body I/O when the total order and correction semantics are proven.
- **Purpose-built object postings:** coalesced ranges and bounded postings budgets are more relevant than copying a local-disk index layout unchanged.
- **Broad product workload:** LangSmith supplies a meaningful comparison surface for tracing, evaluation, monitoring and dataset consumers, not merely table scans.

#### Evidence gaps and architectural differences

The public material does not by itself establish v0.12's complete receipt-cut protocol, multi-domain cut sets, continuous-query repair ownership, atomic cross-page window movement, privacy-aware training release semantics or populated 1 PB operating-state gate. That is not a claim of absence; it means those properties must be tested through a supported baseline rather than inferred from architecture diagrams.

SmithDB's published service latencies are reference measurements, not a reproducible guarantee for this corpus, concurrency, durability or cost perimeter. v0.12 therefore retains paired environment-runs, independent ground truth, complete-answer checks and a fully loaded TCO perimeter.

Three further gaps follow from the re-check. The published latency table gives P50 and P99 for five workloads and P50 and P95 for thread filtering, so it supplies no P95 for the four cells the framework scores at P95, and its ingestion row does not state an end boundary; the framework's v0.12 budget rule addresses both. What a client acknowledgement covers while a batch's index is still on the ingestion node's local disk is not stated and belongs under diligence question 1. The analyzer's stop-word removal and 256-character term cap are documented exclusions that bear directly on the framework's complete-literal search requirement.

#### Adopt or test

1. Implement and differential-test newest-first bound-aware selection with late materialization.
2. Compare native Lance indexes, an object-optimized posting layout and any Tantivy-derived sidecar at equal exact answers.
3. Measure metadata-only pages separately from full-payload reads.
4. Use LangSmith as the paired product comparator where equivalent deployment, durability and cost inputs are available.
5. Do not replace Lance or the native Rust worker solely from vendor-published latency tables.
6. Seed the posting-layout benchmark with SmithDB's published parameters alongside the framework's own: 1 MB gap bridging, 16 MB coalesced windows and a 32 MB postings budget per row group.
7. Where licensing permits, prefer the documented self-hosted SmithDB deployment as the paired comparator, because its durability, cache and cost inputs can be observed.

### 4.2 Braintrust, Brainstore and Tantivy

#### Documented architecture

Braintrust separates a Braintrust-managed control plane from a data plane that runs as Braintrust-hosted SaaS, in the customer's cloud account operated by Braintrust (BYOC), or self-hosted and operated by the customer. Its data-plane API is TypeScript/Node.js. PostgreSQL stores metadata, object-storage pointers and aggregate statistics, not the primary AI trace records; Redis supplies caching/coordination and Brainstore transaction-ID assignment. The same page describes Brainstore as a streaming Rust engine whose nodes are stateless because object storage is the source of truth, and it defines three node roles: writers, readers for ad-hoc queries and fast readers that serve predictable UI queries in isolation. [Braintrust architecture](https://www.braintrust.dev/docs/admin/architecture)

Brainstore's write path appends each ingest request to a WAL on object storage; the documentation describes every ingested span as becoming a WAL entry. Processing assigns records to loosely time-ordered segments and colocates a trace's spans. Compaction produces inverted, row, column, vector and Bloom-filter structures. Readers merge unprocessed WAL entries, processed-but-uncompacted entries and indexed segments. Customer data is partitioned per customer. Queries parse BTQL or SQL into an AST, bind fields, push down filters, prune projected fields and stream results. [Brainstore architecture](https://www.braintrust.dev/blog/brainstore-architecture)

The 6 April 2026 architecture article says the Tantivy-backed format remains in use alongside additional formats. It also describes a bounded ephemeral real-time structure containing IDs/timestamps for latest-trace and trace-by-ID paths. This is useful evidence for a hot read optimization, but it is not the same as a portable exact receipt vector covering every operator and page.

Braintrust published further engineering articles during 2026. *Nitro* (24 September) keeps Tantivy's storage format and replaces the synchronous search path with an asynchronous one: storage reads and CPU work get separate concurrency limits, file tails are prefetched in one request and nearby reads are coalesced. The article's own explanation is that Tantivy's memory-mapped design suits local disk, while a cache miss on object storage costs a network round trip. Braintrust reports a production A/B test in which full-text search ran more than twice as fast, and cold-cache gains of roughly two to four times on selected slow query shapes. *Shingled Bloom filters* (7 July) add trigram token shingles to the per-segment filter so that a phrase query can skip segments; the reported test slice was about 290 GB. *The Trace Lake* (3 November) was identified but not reviewed. All figures are vendor-reported. [Nitro](https://www.braintrust.dev/blog/nitro) · [Shingled Bloom filters](https://www.braintrust.dev/blog/brainstore-phrase-search) · [The Trace Lake](https://www.braintrust.dev/blog/trace-lake)

#### Strengths relevant to v0.12

- **Trace-colocated segments:** physical layout matches replay and tree reconstruction, reducing scatter for a common access path.
- **Explicit read-tier merging:** WAL, recent processed data and compacted segments are treated as separate coverage classes rather than pretending one index is current.
- **Role separation:** fast readers for bounded UI operations acknowledge that interactive trace lookup and general analytics have different plans and resource envelopes.
- **Pragmatic index diversity:** row, column, inverted and filtering structures can coexist by workload instead of forcing every query through one index type.
- **Tantivy experience:** Brainstore provides a real counterpoint to SmithDB's decision not to adopt Tantivy directly; object-store integration details and workload matter more than library popularity.

#### Evidence gaps and architectural differences

The reviewed public evidence does not establish the framework's exact per-ordinal receipt membership, cross-domain immutable cut sets, fenced continuous repair, one-domain atomic old/new-key movement, schema migration across training pins or complete erasure/replay governance. Public scale/freshness statements are vendor-reported until reproduced under the matched protocol.

Brainstore's real-time merge model is an important comparator for `LIVE_MEMWAL`, but a v0.12 live reader must additionally prove the registered frontier, abort holes, derived dependencies and policy epoch on every split. Merging “all visible tiers” without that proof is insufficient.

Braintrust describes WAL entries as readable as soon as they reach object storage and calls the result strongly consistent; its architecture article adds that the real-time merge is bounded by time and memory budgets. Neither statement defines a portable cut that a second client can pin across pages, and the bound implies a fallback behaviour that has to be observed under load. [Brainstore benchmarks](https://www.braintrust.dev/blog/brainstore-benchmarks)

#### Adopt or test

1. Add trace-colocation and hot-segment layouts to the Lance compaction experiment matrix.
2. Model WAL/recent/compacted coverage explicitly in `EXPLAIN`, with exact sealed fallback.
3. Compare a bounded latest/by-ID hot directory against ordinary indexed scans; keep it rebuildable and cut-aware.
4. Prototype a Tantivy-derived or Tantivy-inspired sidecar only with versioned row addresses, deletion/remap rules, exact residual scans and object-I/O accounting.
5. Test fast-reader isolation under concurrent compaction and a hot tenant rather than assuming a separate role guarantees tail latency.
6. Give any sidecar or posting reader an asynchronous I/O schedule with separate limits for storage requests and compute, footer prefetch and range coalescing, and measure it against the synchronous path at equal answers.
7. Trial per-segment token-shingle Bloom filters for phrase pruning under index I12, with exact verification of survivors and with filter size and build cost reported.

### 4.3 Langfuse

#### Documented architecture

Current self-hosting documentation identifies Langfuse v4. ClickHouse acquired Langfuse on 16 January 2026; the announcements state that Langfuse remains open source under its MIT licence for core features and that Langfuse Cloud continues as a standalone service. Its application components are Langfuse Web and Langfuse Worker, with an optional AI gateway. PostgreSQL handles transactional data; ClickHouse stores traces, observations and scores; Redis/Valkey supplies queue/cache functions; S3-compatible blob storage persists incoming events, multimodal inputs, attachments and large exports. [Langfuse self-hosting](https://langfuse.com/self-hosting)

Incoming trace batches are written to S3 first and only references are queued in Redis. Workers then process events into ClickHouse. Read-heavy analytics use a wide, mostly immutable observations table. Multimodal content can upload directly to S3/blob storage. Self-hosting can run in a VPC or on-premises; some add-on features require a license.

The v3-to-v4 upgrade guide describes the v4 data model. Two new ClickHouse tables replace `traces` and `observations` as the source for reads: `events_full`, an immutable full-fidelity table with one row per observation that also carries trace-level attributes, and `events_core`, a query-optimized projection with truncated input, output and metadata. Traces become root spans in the same table. The tables use a ReplacingMergeTree in which the most recently written version wins. v4 requires ClickHouse 25.12 or later for lightweight updates, the JSON type and full-text search, and PostgreSQL 15 or later; the set of infrastructure components is unchanged from v3. [Langfuse v3 to v4 upgrade](https://langfuse.com/self-hosting/upgrade/upgrade-guides/upgrade-v3-to-v4.md) · [Langfuse joins ClickHouse](https://langfuse.com/blog/joining-clickhouse)

#### Strengths relevant to v0.12

- **Clear responsibility boundaries:** transactional control state, analytical observations, asynchronous work and large objects have distinct stores.
- **Raw-before-queue admission:** persisting incoming batches before enqueueing references is a useful durability pattern and avoids placing full event bodies in a broker.
- **Direct blob upload:** large media need not pass through the analytical table or application worker.
- **Wide immutable analytical projections:** a deliberately optimized read model is simpler than pretending one table serves every transactional and analytical operation.
- **Deployment choice:** VPC/on-premises operation makes it a practical self-hosted application comparator.

#### Evidence gaps and architectural differences

Langfuse's asynchronous worker pipeline is not, by itself, a streaming-SQL engine with v0.12's per-key repair arbitration and verified fast handback. ClickHouse can provide powerful analytical SQL, but the reviewed evidence does not establish an atomic cross-store release spanning raw blobs, receipt frontiers, analytical rows, stream state and training pins. Nor does it establish the framework's exact `ReceiptCut/v2`/`ReceiptCutSet/v1` behavior or authorized retained-input reproduction contract.

Those differences do not diminish Langfuse's usefulness as an observability product. They prevent treating “S3 + queue + ClickHouse” as proof of the framework's release and replay semantics.

Two v4 details sharpen the comparison. Last-write-wins replacement is a different rule from the framework's declared revision chain with explicit conflict records: under it a later write for the same key replaces the earlier one, where the framework would keep both and record a conflict. Full-text search and lightweight updates now depend on a recent ClickHouse release, so a ClickHouse-based accelerator trial should use that release line and re-test exact phrase and leaf semantics on it.

#### Adopt or test

1. Retain the v0.12 separation of receipt metadata, canonical objects, asynchronous projections and external blobs.
2. Use Langfuse ingestion/export shapes as interoperability fixtures, including multimodal references and failed worker retries.
3. If ClickHouse is proposed, first reproduce exact pinned results, correction/deletion behavior, recovery and exit back to Lance.
4. Measure whether a ClickHouse derived replica improves matched analytical p95/TCO enough to justify another copy and its freshness/correctness controls.
5. Keep canonical publication in the framework catalog even if a Langfuse-compatible serving or export path is added.

### 4.4 Phoenix OSS

#### Documented architecture and license

Phoenix OSS documentation describes a containerized web UI, trace collector and SQL backend. SQLite is the default for local/single-user use. PostgreSQL is recommended for production, with minimum supported version 14. One Phoenix instance represents one tenant; multiple instances can share a database for performance scaling or use separate databases/schemas for isolation. The same documentation directs high-volume OLAP requirements to Arize AX/ADB. [Phoenix self-hosting architecture](https://arize.com/docs/phoenix/self-hosting/architecture)

The Phoenix repository currently carries **Elastic License 2.0 (ELv2)**. Its limitations include providing the software to third parties as a hosted or managed service with access to a substantial set of its features. This is a procurement/deployment review item, not a legal conclusion about every possible use. [Phoenix LICENSE](https://github.com/Arize-ai/phoenix/blob/main/LICENSE)

#### Strengths relevant to v0.12

- **Simple developer topology:** a small SQL-backed deployment is useful for local interoperability and correctness fixtures.
- **OpenTelemetry/OpenInference ecosystem:** instrumentation compatibility is more valuable than inventing another trace wire format.
- **Explicit tenant/instance model:** deployment documentation makes an isolation boundary visible rather than implying unlimited built-in multi-tenancy.
- **Clear product boundary:** Phoenix documentation itself distinguishes its SQL-backed OSS deployment from Arize AX for high-volume OLAP.

#### Evidence gaps and architectural differences

Phoenix OSS must not be described as using ADB. The reviewed architecture does not establish versioned Lance-like canonical releases, object-backed PB LSM compaction, continuous repair arbitration, portable live receipt cuts or the v0.12 training-release protocol. Those are additional framework responsibilities, not reasons to misstate Phoenix's purpose.

A shared PostgreSQL database used to scale instances is also not equivalent to the framework's tenant-scoped row/field/path/blob/purpose authorization and policy-epoch delivery checks. Any interoperability deployment must state which layer supplies those controls.

#### Adopt or test

1. Build OTLP/OpenInference producer and consumer fixtures against Phoenix-compatible trace shapes.
2. Include Phoenix as a developer/small-deployment usability and migration comparator where useful.
3. Test import/export of trace IDs, parentage, retries, feedback, multimodal references and late spans against independent expected rows.
4. Perform an ELv2 and deployment review before embedding, redistributing or offering Phoenix-based functionality as a service.
5. Use Arize AX evidence only for AX, never to claim Phoenix OSS has a petabyte analytical engine.

### 4.5 Arize AX and ADB

#### Documented architecture

Arize AX exposes REST/GraphQL services and accepts files, tables and OTEL traces through push/pull ingestion. Its self-hosted core-component documentation separates customer object storage, local regenerable caches and PostgreSQL operational/metadata state. In self-hosted AX, observability data resides in the customer's object storage; local PVCs hold only regenerable cache. The self-hosting prerequisites list two object-storage buckets, for Gazette and ArizeDB, and the architecture page lists application monitoring through “Arize Call Home” among the deployment components. [AX self-hosted core components](https://arize.com/docs/ax/selfhosting/architecture/core-components)

Arize's self-hosting page describes ADB as an advanced OLAP analytics query engine and says it is “not a traditional database”; the adb concept pages call the same component Arize's proprietary, AI-native OLAP database. Both descriptions are Arize's own, and v0.11 attributed the quotation to the wrong page. The concept pages state that adb keeps data in open formats, naming Parquet and Iceberg, uses Apache Flight to move data to query engines and clients, separates stateless query engines from object storage and runs as the ArizeDB component when AX is self-hosted. A feature called Data Fabric continuously syncs traces, evaluations and annotations to the customer's own warehouse in Iceberg format. AX is available as a managed or self-hosted commercial platform. [ADB overview](https://arize.com/docs/ax/concepts/adb/overview) · [adb in AX](https://arize.com/docs/ax/security-and-settings/adb)

#### Strengths relevant to v0.12

- **Customer-object-storage deployment:** self-hosted data placement can support residency and infrastructure-control requirements.
- **Regenerable local cache:** treating local state as disposable aligns with object-backed recovery and reduces node-local recovery coupling.
- **Separate operational metadata:** PostgreSQL's operational role is distinct from analytical observability data.
- **Managed analytical product:** AX can be a commercially supported comparator for organizations that prefer to buy rather than operate the serving stack.

#### Evidence gaps and architectural differences

ADB petabyte or sub-second statements, and the benchmark tables on Arize's adb pages that compare it with unnamed platforms, are vendor claims unless independently measured on the registered workload. Open file formats and the Data Fabric sync are a documented export path that v0.11 did not record. They do not by themselves expose Lance-equivalent table versions, framework receipt cuts or repair-state lineage, and whether the synced tables carry stable IDs, revisions, causal edges, attachments and deletion state is the test in item 2 below. Self-hosting the data plane also does not by itself prove a low-cost exit or the ability to reproduce a training dataset outside AX, and the call-home component has to be assessed against the deployment's perimeter rules.

Phoenix OSS and AX therefore require separate benchmark rows, separate deployment/cost assumptions and separate capability evidence.

#### Adopt or test

1. Use AX as a managed/self-hosted commercial comparator, not as evidence about Phoenix OSS internals.
2. Exercise Data Fabric and any other export path, and require a full logical export with stable IDs, revisions, causal edges, attachments, policy/lineage and deletion state before considering dependency.
3. Test exact pinned reads, late corrections, role revocation, privacy deletion and restore through the public product surface.
4. Verify cache rebuild time and object-request cost after node loss rather than counting only warm-cache query latency.
5. Admit AX/ADB as an external accelerator or managed alternative only after matched quality, freshness, TCO and exit gates pass.

### 4.6 Amazon Bedrock AgentCore

#### Documented architecture

The AWS developer guide divides AgentCore observability into tracing/telemetry, metrics/monitoring and audit logging. AgentCore emits standardized **OpenTelemetry-compatible** telemetry. Its dashboards are powered by Amazon CloudWatch, and the guide states that AgentCore metrics, spans and logs are stored in CloudWatch. Users can inspect them in the AgentCore/CloudWatch consoles or download them through AWS CLI/SDKs. CloudTrail records service API activity for covered AgentCore capabilities. [AgentCore observability developer guide](https://docs.aws.amazon.com/bedrock-agentcore/latest/devguide/observability.html)

The AWS onboarding sample demonstrates Runtime metrics/spans, CloudWatch GenAI Observability, session correlation, CloudWatch Logs query/export, Transaction Search setup and ADOT configuration. The sample is supporting implementation evidence; the developer guide is the primary product contract used here. [AWS observability sample](https://github.com/aws-samples/sample-amazon-bedrock-agentcore-onboarding/blob/main/04_observability/README.md)

The configuration guide adds two operational facts. Viewing AgentCore spans and traces requires a one-time enablement of CloudWatch Transaction Search, and CloudWatch's AgentCore observability names OpenInference, OpenLLMetry, OpenLit and Traceloop as supported instrumentation libraries. [Configure AgentCore observability](https://docs.aws.amazon.com/bedrock-agentcore/latest/devguide/observability-configure.html)

#### Strengths relevant to v0.12

- **Managed telemetry path:** AgentCore-hosted agents can be observed without building a new runtime instrumentation layer.
- **OTel compatibility:** the framework can consume compatible telemetry through its Rust OTLP admission boundary.
- **CloudWatch operations integration:** metrics, logs, traces, consoles and AWS audit tooling fit teams already operating on AWS.
- **Export possibility:** CLI/SDK access supports an integration path for independent canonical retention, subject to field-fidelity and completeness testing.

#### Evidence gaps and architectural differences

AgentCore Observability is not an open canonical trajectory database or a streaming/batch SQL release protocol. CloudWatch storage, indexing, retention, sampling, export, IAM, KMS, deletion and pricing must be evaluated in the actual AWS configuration. OTLP compatibility does not prove lossless replay of every AgentCore field, original payload bytes, causal attempt identity or revision conflict.

The reviewed evidence does not establish v0.12's immutable cross-table releases, late-repair ownership, schema-state migration, revocable learning snapshots or 1 PB mixed-workload gate. Those belong to the framework if it ingests AgentCore telemetry.

#### Adopt or test

1. Build an AgentCore/ADOT ingestion fixture with session, runtime, gateway, memory and tool spans where applicable.
2. Preserve original OTLP payloads and map source-specific IDs/revisions without collapsing independent actions that have identical content.
3. Test CloudWatch export completeness, ordering, duplication, delay, sampling and late spans before using export as a replay source.
4. Compare CloudWatch-only operations with framework canonical retention on investigation completeness and fully loaded cost.
5. Position AgentCore as a managed telemetry source/integration, not as a replacement for the canonical Lance release store.

### 4.7 Adjacent engines screened in v0.12

The framework's P0S step compares OpenObserve and GreptimeDB for trace queries (Part II §2 and Part V §1), yet v0.11 of this comparison covered neither. This section records what public material establishes about them and about one further engine with a closely related architecture. It is a screening, not a deep review: no fixture was run, and each row needs the §2.3 perimeter before it supports a decision.

| System | Documented architecture | Relevance | Boundary |
|---|---|---|---|
| OpenObserve | Rust; logs, metrics and traces stored as Parquet on object storage; DataFusion query engine; native OTLP ingestion; AGPL-3.0 open-source edition with separate enterprise and cloud editions. Its platform page says it stores Parquet instead of maintaining inverted indexes. | The framework's P0S trace-query comparator. Shows how far Parquet statistics and scans go without postings. | AGPL-3.0 obligations need the IMPL-01 licence review. Exact phrase, leaf and path semantics, receipt cuts and correction handling are not established. |
| GreptimeDB | Rust on Arrow and DataFusion; compute/storage separation with object storage as primary storage; OTLP ingestion; SQL and PromQL, with the Jaeger query API for traces; inverted, skipping and full-text indexes; Apache-2.0 core. | The framework's second P0S trace-query comparator and a permissively licensed reference for unified observability storage. | General observability engine. Agent-trajectory identity, revision folding, governed exports and the release protocol remain framework work. |
| Pydantic Logfire (`fusionfire`) | Pydantic describes its Logfire datastore as a disaggregated analytical database written in Rust on DataFusion and Arrow, with Parquet on object storage, compaction, schema evolution across rolling deploys and incremental materialized views. | The closest public architectural analogue to the framework's Rust, DataFusion and object-storage direction, with published engineering notes on struct-field pushdown and dynamic shredding. | Proprietary engine behind a hosted product. The evidence is a role description and engineering articles; no storage contract was reviewed. |
| ClickHouse text index | ClickHouse published a redesign of its full-text index for object storage in March 2026 and describes full-text search as generally available. Langfuse v4 requires ClickHouse 25.12 or later, partly for full-text search. | A third data point for §7.2 and the relevant baseline for any ClickHouse `ACCELERATOR` trial. | Vendor engineering article; no measurement on this corpus. |

**Named but not reviewed.** MLflow Tracing, Comet Opik, Datadog LLM Observability, W&B Weave, Helicone, Galileo, HoneyHive, Portkey, AgentOps, SigNoz and OpenLLMetry appear in 2026 market comparisons. None was examined for this edition and no statement about their architecture is made. Add one only when a deployment proposes it as a baseline, and then under the §2.3 perimeter.

[OpenObserve platform](https://openobserve.ai/platform.md) · [OpenObserve README](https://github.com/openobserve/openobserve/blob/main/README.md) · [GreptimeDB product page](https://greptime.com/product/db) · [GreptimeDB repository](https://github.com/GreptimeTeam/greptimedb) · [Logfire datastore role](https://pydantic.dev/jobs/principal-datafusion-engineer) · [ClickHouse text index for object storage](https://clickhouse.com/blog/clickhouse-full-text-search-object-storage)

## 5. Benchmark and interchange artifacts

### 5.1 AgentLogsBench

#### Current documented workload

The AgentLogsBench repository describes **20 main-track queries, Q01–Q20**, over an `agent_observations` table. These identifiers belong to that benchmark and MUST NOT be confused with the framework's Q01–Q16 product/query inventory. Supported engines listed by the repository are ClickHouse, Apache Doris, Elasticsearch, OpenSearch, PostgreSQL and DuckDB. Inputs are NDJSON observation shards with promoted stable columns and dynamic `payload`; workload families include keyword/phrase retrieval, trace replay, tool-failure triage and analytical rollups. [AgentLogsBench repository](https://github.com/velodb/agentlogsbench)

The current public scale tiers are approximately 1M, 10M and 100M rows; 1B is roadmap material rather than a wired public download. The reference host is AWS `m6i.8xlarge`, 10 TB gp3 and Ubuntu 24.04. The repository protocol states serial queries, one warmup, five measured runs, a 900-second timeout and cache disabled where supported. Scoring normalizes each query against the fastest valid engine and uses geometric mean with median latency. An older/vendor description with three runs or different cold/hot presentation must not override the pinned repository edition.

**v0.12 verification status.** The repository README could not be retrieved in the v0.12 pass, so the tier, host and protocol figures in the preceding paragraph are carried from v0.11 and are *not re-verified*. What was verified: VeloDB's organization listing shows the repository as Apache-2.0 and last updated on 20 September 2026, and VeloDB's 15 May 2026 article confirms the 20 queries, the `agent_observations` table, the six engines and the m6i.8xlarge host. That article describes three runs per query with the first reported as cold and the third as hot, tiers of 10M–30M and 100M–300M rows, and a family mapping of phrase search (Q05, Q08, Q11, Q13, Q15), dynamic JSON filters (Q07, Q10, Q12, Q16–Q20), ordered replay (Q03, Q04) and dashboard refreshes (Q01, Q02, Q06, Q09, Q14). VeloDB is the company behind Apache Doris, which leads its own leaderboard, so the published ranking is a vendor result. Pin the commit and read the protocol from the pinned README before any run. [VeloDB article](https://www.velodb.io/blog/agentlogsbench-apache-doris-in-ai-observability) · [VeloDB repositories](https://github.com/velodb)

#### What it establishes

AgentLogsBench is useful for comparing physical layouts, JSON/text access, replay filters and analytical rollups on a common observation corpus. It can expose obvious scan amplification, weak text paths and storage-engine overhead.

#### What it does not establish

A single-table storage workload does not prove:

- distributed exact receipt cuts or multi-domain cut sets;
- concurrent ingestion, continuous queries and read pages;
- late corrections, repair ownership or transitive invalidation;
- compaction/GC races and stale-writer fencing;
- row/field/path policy revocation and privacy deletion;
- versioned schema/state migration;
- backup/restore, training-release reproducibility or ATIF fidelity;
- representative physical/catalog state at 1 PB or an expansion path to 5 PB.

The public 100M-row tier is not a petabyte production qualification. v0.12 must retain its independent mixed-load, failure-injection and populated-metadata tests.

#### Required extension

Pin the repository commit and corpus hashes, then add distributed shards, cold-cache stratification, concurrent writers/readers, late events, compaction, exact sealed/live equality, deletion and recovery. Publish load time, index/build time, physical bytes, object requests, memory, query errors and cost alongside median/tail latency. Keep the original 20-query score as a baseline diagnostic and report framework extensions separately so scores remain interpretable.

### 5.2 TRAIL

TRAIL contains **148 annotated traces and 841 errors**, derived from GAIA and SWE-Bench-related agent executions. It uses structured OpenTelemetry/OpenInference-style traces and a taxonomy spanning reasoning, system execution and planning/coordination errors. [TRAIL paper, v3](https://arxiv.org/html/2505.08638v3) · [TRAIL repository](https://github.com/patronus-ai/trail-benchmark) · [TRAIL dataset](https://huggingface.co/datasets/PatronusAI/TRAIL)

The paper's reported 11% best result is a historical result for that evaluation, not a current leaderboard claim. TRAIL measures diagnostic difficulty and error localization/classification quality; it does not measure ingestion throughput, query latency, storage footprint or recovery.

The paper's current arXiv revision is v3 of 23 June 2025; v0.11 cited v1. The Hugging Face dataset is gated: access requires agreeing to share contact information and accepting a condition against resharing the submissions set. Record those terms with the frozen dataset version and confirm that the intended evaluation, storage and reporting comply before the split is used.

For v0.12, TRAIL is a **held-out** diagnostic evaluation:

1. freeze the dataset/version, label mapping and split before model or prompt development;
2. export only the authorized trajectory projection needed by the diagnostic model;
3. record model/prompt/tool versions, release digest and ATIF/Arrow adapter versions;
4. report error detection, localization and classification separately, with abstentions and confidence intervals where appropriate;
5. never tune on the held-out labels and then present the result as generalization;
6. use failures to improve diagnostic export completeness, not as evidence that Lance or an index is faster.

### 5.3 Harbor ATIF

The Harbor Agent Trajectory Interchange Format is a JSON specification for interaction history, reasoning/actions/observations, debugging, visualization, SFT and RL. Harbor supplies Pydantic models and validation. Current documentation identifies **ATIF-v1.8**, which adds audio content parts; v1.7 added embedded subagent trajectories and per-document trajectory IDs, and Harbor accepts v1.0 through v1.8. Several independent implementations checked on 22 November 2026 still pin v1.7, so an interoperability claim names the revision on both sides; version-sensitive adapters must pin the actual schema rather than following an unversioned “latest.” Validation covers schema structure, sequential step IDs, tool-call references, timestamps and referenced local images, with current multimodal and subagent-related extensions. [ATIF RFC](https://github.com/harbor-framework/harbor/blob/main/rfcs/0001-trajectory-format.md) · [Harbor ATIF documentation](https://docs.harborframework.com/agents/atif)

ATIF is an **interchange contract**, not the physical database or replay journal. v0.12 should implement it as follows:

- select an immutable authorized source release and exact dependency closure;
- pin the ATIF schema and adapter version in the export manifest;
- preserve source release, trace/run/attempt IDs, revisions and source intervals in mapping metadata;
- distinguish observations, independent actions, retries and causal edges even when message payloads are identical;
- validate sequential steps, tool references, timestamps and local media references;
- record unsupported/lossy mappings and policy exclusions explicitly rather than silently dropping them;
- group train/test splits by continuation family to prevent leakage;
- bind the export to current policy and revocation state on every resumed publication;
- reproduce logical rows only for authorized retained inputs after later erasure or revocation.

ATIF schema validation alone cannot prove that an export is complete, reproducible or authorized. Those guarantees come from the framework release and governance protocol.

## 6. Cross-system capability matrix

The matrix summarizes the reviewed evidence, not a procurement certification. “Not established” always refers to the exact v0.12 property in the cited public evidence. v0.12 entries are design targets until its gates pass.

| Capability | v0.12 | SmithDB / LangSmith | Brainstore / Braintrust | Langfuse | Phoenix OSS | Arize AX | AgentCore |
|---|---|---|---|---|---|---|---|
| Self-hosted data plane | **Design target:** open CORE | **Documented:** opt-in SmithDB datastore for self-hosted LangSmith on Kubernetes; licensed product | **Documented:** BYOC and self-hosted options | **Documented:** VPC/on-premises | **Documented** | **Documented:** self-hosted option | External / managed AWS |
| Rust storage/query engine | **Design target:** Rust services, DataFusion, Lance | **Documented:** Rust/DataFusion/Vortex for SmithDB | **Documented:** Brainstore is described as a streaming Rust engine with a Tantivy-backed index format; the data-plane API is TypeScript/Node.js | External components; not presented as a Rust engine | Not presented as a Rust engine | Proprietary ADB; implementation language not assumed | Managed service; not applicable |
| Durable raw/object evidence | **Design target:** independent replayable raw evidence | Object-backed engine; exact raw/replay contract not established by reviewed material | **Documented:** object-storage WAL and segments | **Documented:** incoming batches and blobs in S3 | SQL-backed trace records; independent raw replay contract not established | Customer object storage in self-hosted AX; exact raw replay contract not established | CloudWatch storage/export; fidelity must be tested |
| Versioned canonical table releases | **Design target:** immutable Lance releases and dependency closure | Partial / different: object-backed LSM and Vortex versions; framework-equivalent public release contract not established | Partial / different: segments and compaction; framework-equivalent release contract not established | Partial / different: ClickHouse/projections plus object events; cross-store release contract not established | Not established | Partial / different: open Parquet/Iceberg files and Data Fabric sync are documented; framework-equivalent public cuts not established | Not established |
| Exact committed live cuts | **Design target:** sealed fallback plus qualified `ReceiptCut/v2` | Not established for per-ordinal cross-tier cuts | Partial / different: real-time tier merging; exact public cut semantics not established | Not established | Not established | Not established | Not established |
| Authorized multi-domain live cut | **Design target:** `ReceiptCutSet/v1` with fail-closed coverage/revocation | Not established | Per-customer partitioning is documented; equivalent composed cut is not established | Not established | One instance represents one tenant; equivalent composed cut is not established | Not established | External AWS account/resource composition; equivalent cut not established |
| Continuous SQL with fenced late repair | **Design target:** native Rust worker, FAST/REPAIR arbitration and verified handback | Not established in reviewed SmithDB material | Not established | Partial / different: asynchronous workers into analytical tables, not the same arbitration contract | Not established | Not established | Not established |
| Atomic old/new-key movement | **Design target:** one serializable publication write set/domain | Not established | Not established | Not established | Not established | Not established | Not established |
| Historical analytical SQL | **Design target:** DataFusion/Flight SQL | **Documented:** DataFusion and SQL-facing workloads | **Documented:** BTQL/SQL parsed to AST | **Documented:** ClickHouse analytical data; public SQL surface depends on deployment | **Documented:** SQL backend; product query surface differs | **Documented:** proprietary OLAP query engine and APIs | External / CloudWatch query tools rather than framework SQL |
| Trace-aware text/JSON search | **Design target:** strict JSON states, exact coverage and authorized residual scans | **Documented:** custom object-aware inverted index and JSON/query workloads | **Documented:** inverted indexes and Tantivy-backed format among others | ClickHouse/application search capabilities; exact framework semantics require fixtures | Product tracing/search surface; exact framework semantics require fixtures | Product/ADB analytical surface; exact framework semantics require fixtures | CloudWatch/GenAI observability search; exact trajectory semantics require fixtures |
| Schema evolution across state and training pins | **Design target:** SCH-01–73 migration protocol | Not established as one public cross-consumer contract | Not established as one public cross-consumer contract | Not established as one public cross-consumer contract | Not established | Not established | Not established |
| Reproducible, revocable SFT/RL exports | **Design target:** immutable authorized releases plus ATIF/Parquet | LangSmith datasets/evaluation workflows are relevant; exact v0.12 contract not established | Evaluation/product workflows are relevant; exact contract not established | Evaluation/dataset workflows are relevant; exact contract not established | Evaluation workflows are relevant; exact contract not established | Evaluation workflows are relevant; exact contract not established | Not established as a canonical training-release contract |
| Privacy deletion across derived state | **Design target:** suppression, purge, hold, restore and export controls | Requires live product/deployment verification | Requires live product/deployment verification | Requires live deployment verification across S3/Redis/ClickHouse/PostgreSQL | Requires live deployment verification | Requires live product/deployment verification | External AWS retention/deletion configuration and verification |
| Independent measured 1 PB mixed gate | **Design target:** not yet measured | Not established by reviewed public evidence | Vendor scale claims are not independent reproduction | Not established by reviewed evidence | Phoenix documentation directs high-volume OLAP to AX | Vendor ADB scale claims require independent reproduction | Not established for this framework workload |
| Open versioned trajectory interchange | **Design target:** ATIF adapters over releases | External adapters/export verification | External adapters/export verification | External adapters/export verification | OpenTelemetry/OpenInference interoperability; an ATIF v1.7 upload-as-spans helper is documented; export fidelity separately tested | Iceberg sync through Data Fabric is documented; ATIF requires an adapter and export verification | OTLP-compatible telemetry; ATIF requires an adapter |
| Licence and source availability | **Design target:** framework-owned Rust services on Apache-2.0 Lance, Arrow and DataFusion | Proprietary; a self-hosted edition and a public container image exist, licence not reviewed | Proprietary engine; SaaS, BYOC and self-hosted editions | MIT core with licence-key add-on features; owned by ClickHouse since January 2026 | Elastic License 2.0 | Proprietary; managed or self-hosted | Managed AWS service |

## 7. Direct architectural conclusions

### 7.1 Canonical format: no competitor-driven replacement

Lance remains the canonical candidate because v0.12 needs versioned columnar tables, stable field identities, snapshots, JSON/index evolution, blob references and reproducible training pins under one catalog protocol. SmithDB/Vortex, Brainstore segments, ClickHouse tables, ADB and CloudWatch each provide useful comparison points, but public claims do not demonstrate the complete required release/governance contract.

This is a **reversible qualification decision**, not a claim that Lance is universally fastest. G0/P0S must compare representative scans and operational costs. A later primary-store replacement would require a new design for snapshots, transactions, indexes, compaction, retention, deletion and exit—not merely a faster benchmark cell.

### 7.2 Tantivy versus custom object indexes: measure both, copy neither blindly

Brainstore and SmithDB supply genuinely different engineering evidence:

- Brainstore shows that Tantivy-derived indexing can be part of a production trace-segment architecture.
- SmithDB explains why direct Tantivy adoption did not fit its object-store/DataFusion/Vortex integration and instead optimizes object GETs, ranges and postings budgets.
- Braintrust's September 2026 Nitro work narrows the gap between those positions. It keeps Tantivy's storage format and changes how reads are scheduled on object storage, so the index format and the I/O schedule are separable decisions.
- ClickHouse redesigned its text index for object storage in 2026 in favour of sequential access. All three accounts put request count and read scheduling at the centre of cold latency.

v0.12 should therefore compare:

1. native Lance inverted/JSON/path indexes;
2. a Tantivy-derived sidecar with immutable segment/row-address bindings;
3. an object-optimized posting layout with coalesced ranges and bounded candidate work;
4. exact residual scans for every uncovered or ambiguous case.
5. for candidates 2 and 3, both a synchronous and an asynchronous read schedule, so that format and scheduling effects are reported separately.

All candidates must return the same authorized exact matches at the same cut. Report object requests, bytes read per useful posting byte, build/remap cost, deletion behavior, memory, recall class where approximate, and cold/warm tails. A library name is not a semantic or performance gate.

### 7.3 Asynchronous ingestion is not continuous-query correctness

Langfuse's S3-first workers, Brainstore's WAL-to-segment processing and SmithDB's ingestion/compaction services are valuable admission and maintenance patterns. They do not remove the need for v0.12's explicit stream semantics: aligned source vectors, owner/repair epochs, dirty dependencies, verified handback and atomic old/new-key publication.

Arroyo or another streaming engine may eventually execute a qualified subset, but it must pass the same golden semantic bundle and recovery matrix. No external checkpoint or watermark claim can silently replace those tests.

### 7.4 Managed observability is an integration choice, not canonical lineage

AgentCore, managed LangSmith/Braintrust and managed AX can reduce operational burden. They can also be excellent baselines for user experience and cost. The framework must nevertheless test whether its required raw evidence, exact source positions, revisions, policy history and training lineage can be exported completely. A dashboard screenshot or OTLP endpoint is insufficient evidence of reproducible replay.

### 7.5 Optional accelerators remain derived and replaceable

ClickHouse, GaussDB(DWS), Quickwit, Arize AX/adb or another analytical service may serve a measured workload only if it preserves:

- exact pinned inputs and current policy;
- correction/retraction and deletion semantics;
- freshness and failure reporting;
- restart/recovery and populated-catalog behavior;
- complete logical export and immediate Lance fallback;
- matched answer quality and a favorable fully loaded TCO.

An accelerator never becomes the silent authority for receipts, releases or training lineage.

## 8. Adoption and validation backlog

Phase labels follow the framework's Part V §1, where P1–P5 are counted from the P0S exit. P2S is bounded processing and repair, so live-read and adapter work is not assigned to it; v0.11 of this table did so in two rows.

| Priority | Candidate technique or integration | Framework location | Required decision evidence |
|---|---|---|---|
| P0S | Object-backed scan comparison, including Lance versus alternative table/layout candidates | G0 storage selection | Equal logical answers, cold/warm scans, compaction/maintenance cost, version/exit behavior and dependency compatibility. |
| P0S | MemWAL versus object-plus-catalog segment journal | Durable admission | ACK/replay parity, abort holes, stale-writer fencing after GC, populated recovery and bounded retention. |
| P0S | OpenObserve and GreptimeDB trace-query trial | G0 comparator trials | The framework's named P0S comparison, recorded under §2.3: identical corpus and projections, exact answers, cold/warm tails and licence review. |
| P1/P2 | Trace-colocated compaction and bounded hot directories | Lance layout, I02–I05 | Replay/tree latency, unrelated-history scaling, object requests, remap correctness and exact cut fallback. |
| P2 | Progressive newest-first Top-K plus late materialization | Q03 and `TraceTopK`/`LateFetch` | Exact total order, ties/corrections/hidden winners, page-two equality, metadata-only bytes and no false early stop. |
| P3 | Native Lance versus Tantivy-derived and object-optimized postings | I09–I12 | Exact authorized matches, phrase/leaf semantics, cold object I/O, build/remap/deletion cost and residual coverage. |
| P3 | Asynchronous read scheduling for sidecar and posting readers | I09–I12, `SegmentSearch` | Equal answers; cold and warm tails; object requests; separate storage and compute concurrency limits; no regression at high concurrency. |
| P3 | Per-segment token-shingle Bloom filters for phrase pruning | I12 | Exact verification of survivors; segments and bytes skipped; filter size and build cost; false-positive cost at the registered selectivities. |
| P1 / P4 | Langfuse-style raw/blob/queue/projection separation | Ingestion (P1) and export integration (P4) | Duplicate/lost worker handling, raw-before-queue proof, large-object fidelity and no broker-body dependency. |
| P0S probe, then a separately estimated trial | Competitor-shaped WAL/recent/compacted live merge | Optional `LIVE_MEMWAL` (freshness tier F2) | Registered per-ordinal cuts, derived coverage, revocation, compaction and second-process sealed equality. |
| P1 inbound / P4 export | Phoenix/OpenInference and AgentCore/OTLP interoperability | Adapters | Original-byte retention, IDs/parentage/attempts, late spans, media, duplicate export and loss/ambiguity reports. |
| P4 | ATIF-v1.8 and other explicitly pinned ATIF versions | Learning import/export | Schema validation, lossless/declared-loss mapping, source-release lineage, media/tool references, split isolation and revocation. |
| P5 | AgentLogsBench baseline plus framework extension | Comparative storage trial | Pinned commit/corpus, original score plus separate extension results, concurrency/cold cache/compaction/late/delete/recovery and full cost. |
| P5 | LangSmith paired product trial and other accessible commercial baselines | Product and economic comparison | Equivalent semantics/durability, independent pairs, tail intervals, complete-answer correctness, freshness, TCO and disclosed unsupported cells. |
| Evaluation window | TRAIL held-out diagnostic evaluation | Diagnostic model/export gate | Frozen split/labels, release and model provenance, localization/classification metrics, abstentions and no train/test leakage. |
| Conditional | ClickHouse, DWS, Quickwit, Arize AX/adb or another derived accelerator | `ACCELERATOR` profile | Exact-cut/deletion/recovery/exit parity plus measured performance and economic advantage; otherwise do not adopt. |

## 9. Diligence questions for a live baseline

Before making a procurement or replacement claim, ask each candidate operator to supply reproducible answers to the following:

1. **Admission:** What exact durable objects and metadata exist when the client receives success? How is an ambiguous commit resolved?
2. **Replay:** Can a third process reconstruct every accepted ordinal after compaction, retention and owner loss? What happens to aborted or conflicting retries?
3. **Cuts:** Can two clients pin the same complete source/dependency vector across reads, search, aggregates and later pages?
4. **Multi-domain scope:** How are unequal project frontiers and revocation in only one participating project handled?
5. **Correction:** Can a late event move a result between keys/windows without an intermediate visible generation or stale-fast overwrite?
6. **Schema:** Which table, index, stream-state, replica and training consumers survive each supported migration?
7. **Governance:** How do role/field/path/purpose changes affect open cursors, caches, exports and restored data?
8. **Deletion and hold:** Can the operator demonstrate suppression and physical/derived cleanup across every store while preserving legal hold?
9. **Learning:** Can an authorized customer reproduce the same logical SFT/RL/evaluation rows and prove later revocation?
10. **Scale and exit:** What physical data, metadata population, concurrency and failures were measured at the claimed scale, and how is a complete logical export verified?
11. **Licence and perimeter:** Which components are source-available and under what licence, what does a self-hosted entitlement cover, and what telemetry or call-home traffic leaves the customer perimeter?

An unanswered question remains an open diligence item. It is not scored as a passed capability and is not converted into a negative claim about undocumented internals.

## 10. Final comparison verdict

The competitors validate several design directions already present in v0.12: object-backed immutable data, separate metadata and serving roles, trace-aware physical layouts, progressive reads, asynchronous projections, specialized indexes and OTLP interoperability. They also provide strong candidate techniques for bounded experiments.

They do not remove the framework's distinguishing work: one governed release protocol across raw evidence, canonical tables, continuous state, search indexes, policy and learning exports. In particular, the v0.12 multi-domain live-cut and atomic-publication rules must remain explicit even when a competitor offers real-time merging or high-performance analytical SQL.

The 2026 evidence changes three details and none of the conclusions. SmithDB can now be deployed in a customer's Kubernetes cluster, which makes a paired trial with observable durability and cost inputs more feasible. Brainstore's Nitro work shows that an index format and its object-storage read schedule can be chosen separately. Langfuse's v4 model and its ownership by ClickHouse make ClickHouse the natural accelerator baseline while leaving the release-authority question where it was.

**Decision:** proceed with the sealed-first Rust/Lance CORE design; use the techniques and integrations above only through measured, reversible gates. Do not claim production superiority, 1 PB readiness, 5 PB readiness, exact competitor parity or lower TCO until the corresponding v0.12 qualification evidence exists.

## 11. Primary-source register

Sources were first reviewed for v0.11 and re-checked for v0.12 on **22 November 2026** by web search and page retrieval. The status column says what that re-check reached. *Not re-verified* means the page could not be retrieved and the earlier statement is carried unchanged; it does not mean the statement is wrong. Execution fixtures must additionally pin immutable repository commits, dataset versions and product editions.

| Subject | Primary evidence | v0.12 status |
|---|---|---|
| SmithDB architecture and workloads | [Introducing SmithDB](https://www.langchain.com/blog/introducing-smithdb), 13 May 2026 | Re-verified: stack, LSM design, time-tiered compaction, late materialization, progressive reads and the latency table. |
| SmithDB object-aware inverted index | [Design](https://www.langchain.com/blog/full-text-search-in-smithdb-designing-an-inverted-index-for-object-storage), 10 June 2026 · [Construction/querying](https://www.langchain.com/blog/full-text-search-in-smithdb-constructing-and-querying-our-inverted-index-pt-2), 25 June 2026 | Re-verified. Published limits added in §4.1. |
| SmithDB self-hosting | [Self-host SmithDB](https://docs.langchain.com/langsmith/self-host-smithdb) · [Docker Hub listing](https://hub.docker.com/r/langchain/smithdb) | New in v0.12. Licence terms not reviewed. |
| Braintrust deployment | [Architecture](https://www.braintrust.dev/docs/admin/architecture) | Re-verified at this address. The address cited in v0.11, `docs.braintrust.dev/admin/deployment/architecture`, could not be retrieved. |
| Brainstore | [Architecture, 6 April 2026](https://www.braintrust.dev/blog/brainstore-architecture) · [Nitro, 24 September 2026](https://www.braintrust.dev/blog/nitro) · [Shingled Bloom filters, 7 July 2026](https://www.braintrust.dev/blog/brainstore-phrase-search) · [Benchmarks](https://www.braintrust.dev/blog/brainstore-benchmarks) · [The Trace Lake, 3 November 2026](https://www.braintrust.dev/blog/trace-lake) | Architecture re-verified. Nitro and shingles new in v0.12. Benchmarks article seen as a search excerpt only. Trace Lake identified, not reviewed. |
| Langfuse v4 self-hosting | [Components and storage responsibilities](https://langfuse.com/self-hosting) · [v3 to v4 upgrade](https://langfuse.com/self-hosting/upgrade/upgrade-guides/upgrade-v3-to-v4.md) · [Langfuse joins ClickHouse](https://langfuse.com/blog/joining-clickhouse) | Re-verified. Data model and ownership new in v0.12. |
| Phoenix OSS | [Self-hosting architecture](https://arize.com/docs/phoenix/self-hosting/architecture) · [Licence page](https://www.arize.com/docs/phoenix/self-hosting/license) · [ELv2 license file](https://github.com/Arize-ai/phoenix/blob/main/LICENSE) | Architecture re-verified, including the PostgreSQL 14 minimum and one tenant per instance. Licence confirmed on Arize's licence page; the LICENSE file itself was not retrieved. |
| Arize AX | [Self-hosted core components](https://arize.com/docs/ax/selfhosting/architecture/core-components) · [ADB overview](https://arize.com/docs/ax/concepts/adb/overview) · [adb in AX](https://arize.com/docs/ax/security-and-settings/adb) · [Self-hosting prerequisites](https://arize.com/docs/ax/selfhosting/getting-started/prerequisites) | Re-verified through search excerpts of these pages. Quotation attribution corrected. The adb architecture, real-time-ingestion and performance concept pages were identified and not deep-reviewed. |
| Amazon Bedrock AgentCore | [Observability developer guide](https://docs.aws.amazon.com/bedrock-agentcore/latest/devguide/observability.html) · [Configure observability](https://docs.aws.amazon.com/bedrock-agentcore/latest/devguide/observability-configure.html) · [AWS onboarding sample](https://github.com/aws-samples/sample-amazon-bedrock-agentcore-onboarding/blob/main/04_observability/README.md) | Developer guide re-verified. Sample not re-retrieved. |
| AgentLogsBench | [Repository, workload and protocol](https://github.com/velodb/agentlogsbench) · [VeloDB article, 15 May 2026](https://www.velodb.io/blog/agentlogsbench-apache-doris-in-ai-observability) | Article verified. Repository README **not re-verified**; see §5.1. |
| TRAIL | [Paper, v3](https://arxiv.org/html/2505.08638v3) · [Repository](https://github.com/patronus-ai/trail-benchmark) · [Dataset](https://huggingface.co/datasets/PatronusAI/TRAIL) | Trace and error counts and the 11% result re-verified. Dataset is gated. Repository not re-retrieved. |
| Harbor ATIF | [RFC](https://github.com/harbor-framework/harbor/blob/main/rfcs/0001-trajectory-format.md) · [Current ATIF documentation](https://docs.harborframework.com/agents/atif) | Documentation re-verified at v1.8. RFC text not re-retrieved. |
| Adjacent engines | Links in §4.7 | Screening level only. |
| OpenTelemetry GenAI conventions | [GenAI conventions](https://opentelemetry.io/docs/specs/semconv/gen-ai/) | Development status confirmed on the specification pages; the June 2026 repository move confirmed through secondary sources. |

## 12. Changes from v0.11 and limits of this edition

| Item | v0.11 statement | v0.12 change |
|---|---|---|
| C01 · ADB quotation | “Not a traditional database” attributed to the ADB overview. | The phrase is on the AX self-hosting core-components page; the overview calls adb a proprietary OLAP database. §4.5. |
| C02 · SmithDB self-hosting | Matrix cell “External / edition-dependent”. | Documented opt-in datastore for self-hosted LangSmith on Kubernetes. §4.1 and §6. |
| C03 · Brainstore implementation | Language “not assumed”; reader roles attributed to the blog. | The documentation describes a streaming Rust engine and defines the reader roles. Documentation link updated. §4.2 and §6. |
| C04 · Backlog phases | Live-merge and Langfuse-style work assigned to P2S; inbound adapters assigned to P4. | Relabelled to the framework's phases. §8. |
| C05 · Accelerator candidates | The lists differed between the two documents. | Both now name ClickHouse, DWS, Quickwit and Arize AX/adb. §7.5 and §8. |
| C06 · TRAIL | arXiv v1 cited; access terms unstated. | v3 cited; gated access and the reshare condition recorded. §5.2. |
| C07 · Brainstore WAL wording | “Every ingested span” appended. | The blog says per request and the documentation says per span; both are recorded. §4.2. |
| C08 · 2026 evidence | Absent. | Nitro, shingled Bloom filters, Langfuse v4 and its acquisition, adb open formats and Data Fabric, SmithDB index limits, ATIF v1.8 contents and GenAI convention status. §4 and §5. |
| C09 · Comparator coverage | The framework's own P0S comparators were missing. | OpenObserve, GreptimeDB and Logfire screened; others named as not reviewed. §4.7. |
| C10 · Licence dimension | No matrix row. | Row added. §6. |
| C11 · Source status | One undifferentiated register. | Per-source verification status. §11. |

**Limits.** No product was installed or run and no benchmark was executed for either edition. The re-check read pages through a retrieval tool that returns summaries, so wording-level claims rest on those summaries and on search excerpts. No pricing, contract or support evidence was collected, and the cost perimeter in §2.3 is still entirely open. Vendor documentation changes without notice and several products here changed materially during 2026, so every statement is dated, and a paired trial must re-capture its sources.
