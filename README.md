# Agent Trace

Agent Trace records what an AI agent did during a task. A **trace** connects a run to its tool calls, retries and results. You can open one trace in the browser to investigate a failure, or use SQL and the HTTP API to look for patterns across runs.

A successful run can still contain a failed attempt. In the parcel example, the agent succeeds on its second try. A timeout from the first try arrives later. Agent Trace keeps both versions, so you can see what the operator knew at the time and what the timeout explains. [Try the parcel example](#try-it-locally)

## Current status

**The MVP passed all local software checks. One hardware recovery test remains open.** On 8 December 2026, Agent Trace `d57cf9f` with Lance `a5019f151` passed all 13 enabled query families and all 16 required index trials. All nine engineering features passed their smoke tests and ran their scored comparisons. [Full qualification report](doc/benchmarks/mvp-v0.5-local-qualification.json)

| Check | Result | What the test showed |
| --- | --- | --- |
| Ingest and restart | Passed | At 1,000 events/s for 30 minutes, all 18,000 receipts and 1.8 million events matched the producer’s records across an ingest restart. The segment journal is the approved default. |
| Time until data is readable | Passed | 95% of batches were acknowledged within 6.859 ms. After acknowledgment, 95% became queryable within 1.361 s, against a 5 s target. |
| Reads while new data arrives | Passed | Median read time was 22.1 ms for a whole trace and 22.6 ms for a page of failed runs. The limits were 75 ms and 65 ms. |
| Indexes as history grows | Passed | With 10× more history, planning a cold run lookup grew from two storage requests to three. Warm planning used zero at both sizes. The first page of failed runs read 1.172× as many bytes. Both growth limits were 2×. |
| Corrections and access | Passed | Recomputed cost and latency after late corrections, paged across projects under the reader’s grants, and checked attachment reads after revocation and erasure. |
| Investigation tools | Passed | Tests found the runs supporting a match, grouped related failures, captured subprocess and TLS timing on Linux, and replayed recorded tool responses without calling the live tool. |
| Browser viewer | Passed | On a 100,000-span trace, WebGL2 and WebGPU each drew 95% of frames within 16.7 ms on an RTX 3060, with zero dropped frames. |
| Loss of a replica host and disk | **Open** | The local quorum test passed with three processes on one filesystem. The remaining E21 trial must retire a host and its NVMe disk, replace the replica, and verify every acknowledged receipt. |

Production capacity is a separate, unrun Stage O trial. Its target is 100,000 logical events/s for 24 hours with 1 PB already retained. [Load and read measurements](doc/Agent_Trajectory_Stage_F_Qualification_v0.1.md) · [Stage plan and qualification history](doc/Agent_Trajectory_MVP_Implementation_Plan_v0.5.md)

## Which queries passed?

Each row is a tested public operation. A **release** is a numbered snapshot. Pinning a query to a release lets you page through the same data after a correction or compaction. Access checks still use the reader’s current permissions.

| Question you can ask | What the test verified |
| --- | --- |
| **Q01 · Can I open this run or fetch several known runs?** | Looked up scoped IDs individually and in a batch. Reading metadata fetched zero attachment-body bytes. The attachment could be fetched with permission and was blocked after revocation. |
| **Q02 · What happened inside this trace?** | Found the root and its members, followed parent and retry links, and resumed the original page after compaction. |
| **Q03 · What are the latest 20 failed runs?** | SQL and HTTP agreed even when runs tied at the page boundary. Cross-project pages included only authorized runs and kept their order. |
| **Q04 · Did the same run meet both conditions?** | Checked whether one run both failed and used service X. A separate query allowed different runs in the trace to satisfy each condition and returned the visible run IDs as evidence. |
| **Q05 · Does this JSON field exist?** | Distinguished an absent field, an explicit null, a literal key named `a.b`, and a nested path through `a` and `b`. Also checked path prefixes and array positions. |
| **Q06 · Which runs have a value in this range?** | Compared numbers, strings and booleans by type, including integers beyond JavaScript’s safe range. Checked that two conditions applied to the same array element. |
| **Q07 · Which runs mention “tool timeout”?** | Searched permitted fields for the exact phrase and its individual words. Also checked token prefixes, substrings, wildcards and exclusions against decoded text. |
| **Q08 · What happened in this conversation?** | Listed a thread’s turns and messages in order and compared statistics for the whole thread with statistics for a selected time window. |
| **Q09 · How do error rate, cost and latency vary by group?** | Checked grouped counts, cost, error rate and 95th-percentile latency. Opened the underlying runs and repeated the original query after a correction. |
| **Q10 · How did two experiments perform on the same examples?** | Compared runs and feedback side by side, checked missing results, and verified the exported comparison after an example’s access was revoked. |
| **Q12 · Which users were active most recently?** | Paged through users by latest activity and checked completed-run counts, tokens and cost when new data changed the order. |
| **Q13 · Can I reopen a saved failure search?** | Reopened a versioned filter at its saved release, counted distinct tag values, and followed a tag to the matching runs under current permissions. |
| **Q15 · What triggered this monitor, and did it recover?** | Followed a versioned rule through feedback, review and export. Redelivering a trigger produced one logical action. A correction produced the recovery transition. |

Three optional query profiles were **disabled** in this build. The suite verified their disabled status. They cover external sharing (Q11), AI-assisted search (Q14), and investigation through MCP (Q16). Recorded tool replay through MCP passed its own test. Of the 19 index requirements, 16 passed, two optional optimizations were disabled (I06 bitmap/label-list and I12 Bloom-filter skipping), and experimental index types were deferred (I18). [Query fixtures and index requirements](doc/Agent_Trajectory_MVP_Implementation_Plan_v0.5.md#query-coverage-before-stage-n)

## Try it locally

You need Git, Docker with Compose v2 and BuildKit, Make, and Python 3.11+. From the repository root, prepare the pinned storage engine and start the stack.

```sh
dev/checkout-lance.sh
make up
```

**1. Send the parcel trace.** Use a fresh local project for this example. The helper reads a named batch from the included fixture and sends it through the CLI in the query container. Run the commands in the same shell.

```sh
send_parcel() {
  python3 -c '
import json, sys
token = sys.argv[1]
batch = json.load(sys.stdin)["batches"][token]
print(json.dumps({"batch_token": token, **batch}))
' "$1" < crates/trajectory-conformance/fixtures/parcel.json |
    docker compose exec -T query trajectory send native -
}

send_parcel B42
```

The response is a **receipt** confirming that the batch is durable. Sending `B42` again returns the original receipt.

**2. Open the trace.** In the viewer, enter scope `default/trajectory`, trace ID `tr7`, and token `trajectory-local` (or your configured `TRAJECTORY_API_TOKEN`). Leave **Release** empty and select **Open trace**. If the writer is still publishing, open it again. Note the release number. Attempt `a1` is open, its retry `a2` succeeded, and the overall run `p7` succeeded. [Open the local viewer](http://127.0.0.1:4319/viewer)

**3. Send the late timeout.** Run `send_parcel B43` and reopen the latest release. Attempt `a1` now shows `timeout`. Enter the earlier release number to see it still marked `open`. This Flight SQL query reads the latest release and returns `p7`, `ok`, and one failed attempt.

```sh
docker compose exec -T query trajectory sql \
  "SELECT run_id, status, failed_attempts FROM trajectory.runs WHERE trace_id = 'tr7'"
```

Run `make down` to stop the services and retain the data volumes. [Parcel fixture](crates/trajectory-conformance/fixtures/parcel.json) · [Compose services and ports](compose.yaml)

## How a trace becomes queryable

1. **Ingest and journal.** Ingest accepts native batches and OpenTelemetry traces over HTTP. The default journal stores batch bytes in MinIO and registers the digest and receipt in PostgreSQL. Reusing a native batch token with different bytes returns HTTP 409.
2. **Writer and release catalog.** The writer applies events and corrections to versioned tables for runs, trace edges and aggregates. It publishes the exact table versions together in PostgreSQL as one release.
3. **Lance storage and indexes.** Lance owns the analytical tables, all physical indexes over trace data, and compaction. For a request such as “latest 20 failures,” Agent Trace supplies the permitted projects, snapshot, filter and sort order. Lance provides indexed access to the matching data.
4. **Query and viewer.** The query service pins the release, enforces permissions and serves results through HTTP, Flight SQL and the CLI. The browser pages through a trace using Arrow. [Architecture and component responsibilities](doc/Agent_Trajectory_Framework_v0.13.md)

## Build the native Lance candidate

For a host build, install Rust 1.96+, a C/C++ toolchain, CMake, pkg-config, OpenSSL development headers, and protoc.

```sh
dev/checkout-lance.sh
cargo build --workspace --locked
```

The helper fetches public Lance v14.0.3, loads 13 bundled commits, and verifies the resulting revision against the repository pin. A checkout that already contains the pin can be reused offline. [Checkout helper](dev/checkout-lance.sh)

## Develop and test

| Command | Purpose |
| --- | --- |
| `make test` | Run the Rust workspace and Python tests. |
| `make infra-up` then `make test-stage-b` | Check ingest receipts, publication and SQL against PostgreSQL and MinIO. |
| `make smoke-mvp` | Exercise the public queries, recovery paths and all nine engineering features. |
| `make benchmark-manifest` | Print the workload and thresholds used for scoring. |
| `make bench-mvp-local` | Run the scored local comparisons after smoke passes on the same build. |

<details>
<summary>Feature switches and deployment settings</summary>

| Feature | How to select it |
| --- | --- |
| Replicated journal (E21) | Set `TRAJECTORY_JOURNAL=nvme`. Run three `trajectory-wal-replica` processes, each with its own `TRAJECTORY_WAL_DIR` and `TRAJECTORY_WAL_LISTEN`. Set `TRAJECTORY_WAL_REPLICAS` and the shared `TRAJECTORY_WAL_TOKEN` on the participating services. [Quorum fixture](crates/trajectory-conformance/tests/step32.py) |
| Identity filters (E22) | Set `TRAJECTORY_IDENTITY=tiered` on the writer. Lance uses Cuckoo and Ribbon filters. Possible matches go through exact lookup. |
| Live Arrow reads (E23) | Set `TRAJECTORY_HOT_ARENA=on` on query and request `LIVE` from the Flight client. The default is a sealed release. |
| JSON search (E24–E25) | Query uses SIMD scanning by default. Set `TRAJECTORY_LEXICAL_SIDECAR=on` on writer and query to use Lance’s decoded JSON index. |
| Query operators (E26) | Set `TRAJECTORY_PHYSICAL_OPERATORS=on` on query or send `"physical": true` on a list or witness request. |
| Similar failures (E27) | Exact comparison is the default. For Lance vector search, set `TRAJECTORY_GROUP_INDEX_DIR` on query and send `"index": "hnsw"` to the groups endpoint. |
| Opt-in process capture (E28) | Run `tools/capture/collect.py` with `--engine aya --tls-profile PROFILE` on a supported Linux worker. The fixture exercises OpenSSL, BoringSSL, rustls and Go TLS. |
| Browser rendering (E29) | Canvas 2D is the default. Select **WebGL2** or **WebGPU** in the viewer. |

Compose starts one project. For multiple projects, each ingest/writer pair has its own PostgreSQL catalog and `TRAJECTORY_SCOPE=tenant/project`. Query reads catalog mappings from `TRAJECTORY_PROJECTS_FILE` and grants from `TRAJECTORY_POLICY_FILE`. With a policy file, unrestricted Flight SQL on the primary project requires `TRAJECTORY_SQL_OPERATOR_TOKEN`. [Multi-project fixture](crates/trajectory-conformance/tests/scoped_stack.py)

</details>

<details>
<summary>Reproduce the full local qualification</summary>

The coordinator needs `psql`, Chrome, Node 22+, and the `wasm32-unknown-unknown` Rust target. The scored Arrow allocation comparison also needs Valgrind DHAT. For hardware renderer trials, use an active display and `TRAJECTORY_BROWSER_GPU=hardware`. The qualified build used `CARGO_PROFILE_DEV_OPT_LEVEL=2` for the services and Lance. Use the same setting for build, smoke and scoring.

Process and TLS capture require a Linux worker with Docker, BTF, tracefs and permission to attach probes. Set `MVP_CAPTURE_HOST` for a separate worker and build the fixtures in its `MVP_CAPTURE_ROOT` checkout so the BoringSSL client can find its libraries. For existing PostgreSQL and MinIO services, set `MVP_SERVICES=existing`, `DATABASE_URL` and `AWS_ENDPOINT_URL`. PostgreSQL needs commit timestamp tracking for the load test. `MVP_RUN_DIR` selects the raw log directory and `MVP_REPORT` selects the report path. [Qualification setup](doc/Agent_Trajectory_MVP_Implementation_Plan_v0.5.md#stage-n--integrated-smoke-tests-and-benchmarks) · [Capture fixture build](tools/capture/fixtures/build.sh) · [All Make targets](Makefile)

</details>

### Run the Stage E benchmark

The standalone segment-journal benchmark runs for 30 minutes. Choose a fresh directory on the disk you want to measure. MinIO needs write access to its data directory as UID 1000.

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

Find the results and producer ledger under `$STAGE_E_DIR/measurement`. Stop the benchmark stack with `docker compose -p trajectory-stage-e -f compose.yaml -f dev/compose.stage-e.yaml down`. [Journal decision and measurements](doc/Agent_Trajectory_Stage_E_Review_v0.1.md)

### Run Stage F

Use the Stage E setup with a fresh directory and run `make bench-stage-f` to add concurrent reads and compare the same lookups at two history sizes. For a shorter correctness check against local services, run `make test-stage-f`. [Stage F results](doc/Agent_Trajectory_Stage_F_Qualification_v0.1.md)
