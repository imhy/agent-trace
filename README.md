# Agent Trace

Agent Trace records what an AI agent did during a task. A **trace** connects the agent's run, its tool calls, and their retries. You can open a trace in the browser to see which attempt failed, use SQL to compare failures across runs, or replay a recorded tool response.

The parcel example below shows why timing matters. The agent succeeds on its second tool attempt. A timeout from the first attempt arrives after the run has finished. Agent Trace lets you inspect both what was known at the time and what the late event explains. [MVP v0.5 plan](doc/Agent_Trajectory_MVP_Implementation_Plan_v0.5.md)

## Build the native Lance candidate

This branch pins the storage engine as the `vendor/lance` Git submodule. It includes native identity filters, the decoded JSON index and bounded ordered reads. From a fresh Agent Trace clone, run the following commands.

```sh
dev/checkout-lance.sh
cargo build --workspace --locked
```

The setup fetches public Lance v14.0.3 and applies the thirteen committed changes from the bundled Git objects. It verifies the resulting commit against the gitlink. An initialized checkout containing the pin can be reused offline. Compose builds from the same checkout, and Stage N verifies its revision and working tree.

## Try it locally

You need Docker with Compose v2 and BuildKit, Make, Python 3.11+, and curl 7.84+. Run the commands from the repository root in the same shell. The first build compiles the Rust services, browser module, and MinIO image and can take a while.

**1. Start the stack and send the first batch.** The helper reads one named batch from the included fixture and posts it to native ingest. Use a project where this parcel fixture has not yet been imported so you can watch the late event arrive.

```sh
make up

send_parcel() {
  python3 -c '
import json, sys
token = sys.argv[1]
batch = json.load(sys.stdin)["batches"][token]
print(json.dumps({"batch_token": token, **batch}))
' "$1" < crates/trajectory-conformance/fixtures/parcel.json |
    curl --silent --show-error --fail-with-body --json @- \
      -H "Authorization: Bearer ${TRAJECTORY_API_TOKEN:-trajectory-local}" \
      "http://127.0.0.1:${INGEST_PORT:-4318}/v1/batches"
}

send_parcel B42
```

The response is a **receipt**. It confirms that ingest durably recorded the batch. The writer polls once a second and publishes a **release**, a numbered snapshot that readers can return to later. Sending the same batch again returns its original receipt.

**2. Inspect the trace before sending the timeout.** Open the viewer, enter the values below and select **Open trace**. If the first read is empty, wait for the writer to publish and select **Open trace** again. [Local trace viewer](http://127.0.0.1:4319/viewer)

| Viewer field | Value |
| --- | --- |
| Project scope | `default/trajectory` |
| Trace ID | `tr7` |
| Release | Leave empty for the latest release |
| Access token | `trajectory-local`, or the value of `TRAJECTORY_API_TOKEN` set before startup |

Click the three rows in the trace. Run `p7` is `ok`, attempt `a1` is `open`, and attempt `a2` is `ok`. The details for `a2` show `retry_of: a1`. Note the release number displayed above the tree.

**3. Send the late timeout and compare the two releases.**

```sh
send_parcel B43
```

With **Release** still empty, select **Open trace** again after the writer publishes. The new release shows `a1` as `timeout`. Both `a2` and the overall run still show `ok`. Enter the earlier release number in the form (digits only) and reopen the trace to see `a1` still marked `open`. [Parcel fixture](crates/trajectory-conformance/fixtures/parcel.json)

The same data is available through Flight SQL. After the timeout appears, this query returns `p7`, `ok`, and one failed attempt.

```sh
docker compose exec -T query trajectory sql \
  "SELECT run_id, status, failed_attempts FROM trajectory.runs WHERE trace_id = 'tr7'"
```

Run `make down` when finished. It stops the services and retains the data volumes.

## How a trace becomes queryable

```mermaid
flowchart LR
    Client["Agent or OpenTelemetry client"] --> Ingest
    Ingest --> Journal["Durable journal"]
    Journal --> Writer
    Writer --> Release["Sealed release"]
    Release --> Query["Query service"]
    Query --> Viewer["Browser viewer"]
    Query --> SQL["Flight SQL and CLI"]
    Query --> API["Investigation API and MCP"]
```

- **Ingest** accepts native event batches and OpenTelemetry traces over HTTP. By default it saves the request bytes in MinIO and registers their digest and receipt in PostgreSQL. Reusing a native batch token with different bytes returns HTTP 409.
- **The writer** folds events and corrections into versioned Lance tables. It publishes the new table versions together in PostgreSQL. Each release includes `raw_receipts`, `events`, `runs`, `trace_edges`, `tool_errors_per_5m`, and `latency_per_5m`.
- **The query service** reads a consistent release for each SQL statement or paginated trace. The browser uses Arrow pages. The investigation API can search authorized JSON fields, find runs that satisfy several conditions and show the evidence for each match, group related failures, or inspect costs and recorded payloads. MCP clients can replay a recorded tool response. [Scoped queries](crates/trajectory-conformance/tests/stage_h.py) · [Tool replay](crates/trajectory-conformance/tests/stage_k.py)

Compose starts one project, `default/trajectory`. In a multi-project deployment, each ingest/writer pair uses its own PostgreSQL catalog and `TRAJECTORY_SCOPE=tenant/project`. On the query service, `TRAJECTORY_PROJECTS_FILE` maps additional projects to their catalogs. `TRAJECTORY_POLICY_FILE` grants access by bearer token, project, run visibility, and JSON path. With a policy file, unrestricted Flight SQL on the primary project requires a separate `TRAJECTORY_SQL_OPERATOR_TOKEN`. [Multi-project fixture](crates/trajectory-conformance/tests/scoped_stack.py)

## Implemented blueprints

All nine blueprints passed smoke on Agent Trace `c2020f8` with Lance `cca04891d`. Set the following variables in the corresponding service environment. [Compose services](compose.yaml) · [Blueprint design and exit checks](doc/Agent_Trajectory_MVP_Implementation_Plan_v0.5.md#stage-m--engineering-blueprint-implementation)

| Blueprint | What it does | Default and selection |
| --- | --- | --- |
| E21 · Replicated write-ahead log | Requires durable writes on two of three replicas before acknowledging a batch. | The segment journal is the default. For quorum mode, set `TRAJECTORY_JOURNAL=nvme` and configure the three replicas as described below. |
| E22 · Cuckoo/Ribbon identity filters | Lance filters normalized event identities within indexed fragments. Ingest registers receipt tokens and digests atomically in the catalog. | Set `TRAJECTORY_IDENTITY=tiered` on the writer. Positive or uncovered identities use exact lookup. |
| E23 · Live Arrow arena | Lets readers share existing Arrow buffers for an active trace. An update builds replacement batches while earlier readers keep their view. | Reads use sealed releases by default. Set `TRAJECTORY_HOT_ARENA=on` on query and request `LIVE` from the Flight client. |
| E24 · SIMD JSON scan | Searches authorized JSON values, including escaped text. | The query service uses SIMD by default. Set `"exhaustive": true` on a search request for the scalar comparison. |
| E25 · Decoded JSON search | Lance indexes decoded paths and leaf values in the pinned runs dataset. The query checks authorized candidates and scans uncovered fragments. | Set `TRAJECTORY_LEXICAL_SIDECAR=on` on the writer and query service to publish and use the Lance `TrigramJson` index. |
| E26 · DataFusion query operators | Resolve visible rows, select ordered results, and find evidence for scoped conditions. | Opt in with `TRAJECTORY_PHYSICAL_OPERATORS=on` on query or `"physical": true` on a list or witness request. |
| E27 · HNSW failure grouping | Retrieves similar failures from a Lance vector index and combines them with trace structure. | Grouping uses exact comparisons by default. Set `TRAJECTORY_GROUP_INDEX_DIR` on query and send `"index": "hnsw"` to the groups endpoint. |
| E28 · Aya process and TLS capture | Observes subprocesses and times TLS reads for OpenSSL, BoringSSL, rustls, and Go TLS on supported builds. | Capture is opt-in. Run `tools/capture/collect.py` with `--engine aya --tls-profile PROFILE` on a probe-capable Linux worker. Add `--sse-stdout` to time the first complete content delta when the client emits an SSE stream on stdout. |
| E29 · Arrow/WASM GPU viewer | Draws compressed Arrow pages with WASM layout and instanced GPU rendering. Page data is copied into WASM and draw buffers are uploaded to the GPU. | Canvas 2D is the default. Select **WebGL2** or **WebGPU** in the viewer, or use `/viewer?renderer=webgl2` or `/viewer?renderer=webgpu`. |

Quorum mode needs three additional `trajectory-wal-replica` processes. Give each its own data directory (`TRAJECTORY_WAL_DIR`) and listen address (`TRAJECTORY_WAL_LISTEN`). Configure ingest, writer, and any query service reading the live journal with the three comma-separated replica URLs in `TRAJECTORY_WAL_REPLICAS`. Use the same `TRAJECTORY_WAL_TOKEN` on those services and the replicas. [Quorum smoke fixture](crates/trajectory-conformance/tests/step32.py)

## What has been verified

| Run | Result |
| --- | --- |
| **v0.5 integrated smoke** · 8 December 2026 · `d57cf9f` | All 13 enabled query families and nine blueprint smoke checks passed with Lance `a5019f151`. The segment load reconciled 4,000 events. The two-tenant rehearsal reconciled 9,600 across a writer restart. [Smoke report](doc/benchmarks/mvp-v0.5-local-qualification.json) |
| **v0.5 scored benchmarks** · 8 December 2026 · `d57cf9f` | All nine comparisons ran and all 16 required index trials passed. The ledger reconciled 1.8 million events with 1.361 s P95 visibility. At 10.05× history, cold P95 point planning grew from two storage requests to three. The remaining qualification is physical E21 host and NVMe loss. [Scored report](doc/benchmarks/mvp-v0.5-local-qualification.json) |
| **v0.5 integrated smoke** · 8 December 2026 · `eaca3dc` | All 13 enabled query families and nine blueprint smoke checks passed with Lance `a5019f151`. The segment load reconciled 4,000 events. The two-tenant rehearsal reconciled 9,600 across a writer restart. [Smoke report](https://github.com/imhy/agent-trace/blob/5c2608490cbbaedaa83489706d7c6ea1d18571fb/doc/benchmarks/mvp-v0.5-local-qualification.json) |
| **v0.5 scored benchmarks** · 8 December 2026 · `eaca3dc` | All nine comparisons finished and 16 required index entries passed. Physical E21 retirement is pending. E29 scored the WebGPU P95 of `16.800000000000182` ms above its 16.8 ms limit at 60.004 FPS with zero dropped frames. [Scored report](https://github.com/imhy/agent-trace/blob/5c2608490cbbaedaa83489706d7c6ea1d18571fb/doc/benchmarks/mvp-v0.5-local-qualification.json) |
| **v0.5 integrated smoke** · 8 December 2026 · `8c14e50` | All 13 enabled query families and nine blueprints passed with Lance `4bb02e1a3`. The two-tenant rehearsal reconciled 9,600 events with zero failed batches across a writer restart. [Smoke report](https://github.com/imhy/agent-trace/blob/c958f86abfd5f6e13d575d71c925465c22bf96c3/doc/benchmarks/mvp-v0.5-local-qualification.json) |
| **v0.5 scored benchmarks** · 8 December 2026 · `8c14e50` | All nine paired comparisons finished. E14 reconciled 1.8 million events with 1.360 s P95 visibility. I03 passed at 1.145× cold bytes. I02 cold point-planning requests grew 3× against the 2× limit. Independent NVMe retirement remains pending. [Scored report](https://github.com/imhy/agent-trace/blob/c958f86abfd5f6e13d575d71c925465c22bf96c3/doc/benchmarks/mvp-v0.5-local-qualification.json) |
| **v0.5 integrated smoke** · 7 December 2026 · `c2020f8` | All 13 enabled query families and nine blueprints passed. The two-tenant rehearsal reconciled 9,600 distinct events with zero failed batches across a writer restart. Capture ran on Linux and the renderer used an RTX 3060. |
| **v0.5 scored benchmarks** · 8 December 2026 · `c2020f8` | All 1.8 million events reconciled. P95 visibility was 5.168 s against 5 s. Cold point-planning requests grew 3× and ordered-page bytes grew 5.171× against 2× at 10× history. Eight blueprints produced scored results. E23 stopped after the first trace page. E21 still needs independent replica loss. [Scored report](https://github.com/imhy/agent-trace/blob/a8b2bbb9b870af0dbf629f003e63acf92f8fe6d0/doc/benchmarks/mvp-v0.5-local-qualification.json) |
| **Production capacity** · Stage O | Pending. The planned trial targets 100,000 logical events/s for 24 hours with 1 PB already retained. |

The E29 frame trial runs on an active display. `TRAJECTORY_BROWSER_GPU=hardware` selects physical-adapter smoke testing. On Linux, `TRAJECTORY_BROWSER_ANGLE=vulkan` selects ANGLE’s Vulkan backend, including on a dedicated X display. The report identifies the renderer that drew each variant.

Stage N can reuse local PostgreSQL and MinIO with `MVP_SERVICES=existing`. Set `DATABASE_URL` to the local administrative database and `AWS_ENDPOINT_URL` to the loopback MinIO endpoint with the Compose fixture credentials. The runner creates and drops a separate database for each phase. PostgreSQL needs commit timestamp tracking for the Stage E load. `MVP_REPORT` selects a separate local report path. For E18 and E28, set `MVP_CAPTURE_HOST` to use a prepared Linux worker over SSH. If neither local Docker nor a worker is available, the report leaves those checks open. The scored phase requires every smoke check to pass on its candidate.

Stage N records Cargo’s effective profile for each service binary and for the Lance storage and indexing crates. To qualify optimized services in the existing debug target directory, export `CARGO_PROFILE_DEV_OPT_LEVEL=2` before building the services and preparing the capture worker. Keep the same setting for `make smoke-mvp` and `make bench-mvp-local`. The report includes the optimization level, debug assertions and artifact hashes for comparing runs.

The scored E23 comparison uses Valgrind DHAT on Linux (`apt-get install valgrind` on Ubuntu). It runs the same Flight gateway and trace corrections in separate heap and copy passes. Its report gives allocation calls and requested bytes, intercepted copy calls and bytes, and the release cuts used for each read. The ordinary gateway supplies the latency samples.

The integrated report records the candidate, commands, artifact hashes and individual verdicts. The Stage G smoke report records the search, ordered-list, cost, latency and payload fixtures. [v0.5 integrated report](doc/benchmarks/mvp-v0.5-local-qualification.json) · [v0.5 Stage G smoke](doc/benchmarks/stage-g-v0.5-smoke.json) · [v0.5 Stage G scores](doc/benchmarks/stage-g-v0.5-qualification.json)

An earlier Stage F run on 24 November 2026 reconciled **1.8 million events in 30 minutes at 1,000 events/s**. Its P95 time from acknowledgment to first visible run was **1.822 seconds** on a Ryzen 7 3700X with a Samsung 990 PRO NVMe, using the development build from checkout `da3ac2e`. [Historical Stage F results](doc/Agent_Trajectory_Stage_F_Qualification_v0.1.md) · [Recorded hardware and build](doc/benchmarks/stage-f-segment.json)

## Develop and test

For host builds, install Rust 1.96+, a C/C++ toolchain, CMake, pkg-config, OpenSSL development headers, and protoc. `make infra-up` starts PostgreSQL and MinIO for the host services. The default local ports are 5432 for PostgreSQL, 9000 for MinIO, 4318 for ingest, 4319 for the viewer and HTTP API, and 50051 for Flight SQL. [Workspace configuration](Cargo.toml) · [Framework](doc/Agent_Trajectory_Framework_v0.13.md)

| Command | When to use it |
| --- | --- |
| `cargo build --workspace --locked` and `make test` | Build and run the workspace and Python tests. |
| `make test-stage-b` through `make test-stage-d` | Exercise receipts and pinned reads, crash recovery, or the Lance MemWAL position probe against local services. |
| `make test-stage-g` through `make test-stage-l` | Run fixtures for search and storage (G), scoped queries (H), failure grouping (I), process capture (J), recorded tool replay (K), or the browser viewer (L). |
| `make smoke-e21` through `make smoke-e29` | Run an individual blueprint fixture against local services. Use the check number in the blueprint table. |
| `make smoke-mvp` | Run the integrated smoke suite with isolated PostgreSQL and MinIO services. |
| `make benchmark-manifest` | Print the frozen workload and thresholds before scoring. |
| `make bench-mvp-local` | Run the scored Stage N comparisons after smoke passes on the same candidate. |
| `make bench-stage-g` | Run the Stage G benchmarks against fresh Stage E infrastructure. The default output is `doc/benchmarks/stage-g-v0.5-qualification.json`. |

For full smoke, install `psql`, the `wasm32-unknown-unknown` Rust target, Chrome and Node 22+ on the coordinator. The capture worker needs Docker and a Linux kernel with BTF, tracefs and permission to attach BPF/perf probes. The coordinator can also serve as the capture worker. The TLS fixture uses Clang's BPF target and uses Ubuntu packages for Go 1.22 and BoringSSL on x86-64. On a separate worker, run `bash tools/capture/fixtures/build.sh` in the checkout selected by `MVP_CAPTURE_ROOT`. The BoringSSL client embeds that checkout’s library directory, so rebuild the fixtures there after moving the checkout. Install the WASM target with `rustup target add wasm32-unknown-unknown`. Set `MVP_RUN_DIR` to choose where raw logs, producer ledgers, and measurement data are stored. [Capture worker setup](doc/Agent_Trajectory_MVP_Implementation_Plan_v0.5.md#stage-n--integrated-smoke-tests-and-benchmarks) · [Capture fixture build](tools/capture/fixtures/build.sh) · [All Make targets](Makefile)

### Run the Stage E benchmark

For a historical segment-journal comparison, choose a fresh writable directory on the disk you want to measure. The default workload lasts 1,800 seconds. PostgreSQL and MinIO run in a separate Compose project. MinIO needs write access to its data directory as UID 1000.

```sh
export STAGE_E_DIR="$(mktemp -d)"
export POSTGRES_PORT=28432 MINIO_PORT=28433
export DATABASE_URL="postgres://trajectory:trajectory-local@127.0.0.1:$POSTGRES_PORT/trajectory"
export AWS_ENDPOINT_URL="http://127.0.0.1:$MINIO_PORT"
export STAGE_E_MINIO_VERSION=RELEASE.2025-10-15T17-29-55Z
export TOKIO_WORKER_THREADS=4 MALLOC_ARENA_MAX=4
make stage-e-infra
make bench-stage-e
```

`mktemp -d` uses the system temporary directory by default. Give it a template on your measurement disk to select another location. Results and producer ledgers are under `$STAGE_E_DIR/measurement`. Stop this benchmark stack with `docker compose -p trajectory-stage-e -f compose.yaml -f dev/compose.stage-e.yaml down`. [Stage E measurements](doc/Agent_Trajectory_Stage_E_Review_v0.1.md)

### Run Stage F

Use the Stage E setup above with a fresh directory and run `make bench-stage-f` as the benchmark command. It adds concurrent reads and compares the same traces at two history sizes. For the shorter correctness fixture, use `make test-stage-f` against local services. [Stage F scale measurements](doc/benchmarks/stage-f-scale.json)
