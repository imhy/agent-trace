# Agent Trace

Agent Trace accepts native and OTLP/HTTP batches, projects them into sealed Lance releases, and serves them through Flight SQL and paginated trace reads. @Sergio approved the [goal and scope](doc/Agent_Trajectory_MVP_Implementation_Plan_v0.1.md#goal-and-decisions) and the [demo and exit checks](doc/Agent_Trajectory_MVP_Implementation_Plan_v0.1.md#demo-script-and-exit-checks).

MVP v0.5 carries forward the implemented A–L baseline. Stage M adds the v0.9 engineering blueprints. Stage N requires integrated smoke tests followed by scored benchmarks for every blueprint. Stage O runs the separate 100,000 events/s, 24-hour trial with 1 PB already retained. [Stage order and dependencies](doc/Agent_Trajectory_MVP_Implementation_Plan_v0.5.md#execution-order-and-stage-dependencies) · [Local qualification](doc/Agent_Trajectory_MVP_Implementation_Plan_v0.5.md#stage-n--integrated-smoke-tests-and-benchmarks) · [Production benchmarks](doc/Agent_Trajectory_MVP_Implementation_Plan_v0.5.md#stage-o--production-performance-on-the-mvp)

## Benchmark results

On 24 November 2026, Stage F sustained **1,000 events/s for 30 minutes** on one Ryzen 7 3700X workstation with PostgreSQL and MinIO on a Samsung 990 PRO NVMe. After a midpoint ingest restart, the final release matched all **1,800,000 acknowledged events** against the producer ledger. All 18,000 batches became visible within the 5-second target. Both stages used the same seeded workload and Cargo development profile. [Qualification report](doc/Agent_Trajectory_Stage_F_Qualification_v0.1.md)

| Measurement | Stage E baseline | Stage F |
| --- | ---: | ---: |
| Durable ingest acknowledgment, P95 | 15.0 ms | 16.8 ms |
| Acknowledgment to first visible run, P95 | 337.890 s | 1.822 s |
| Final publication after the load ended | 281.788 s | 0.538 s |
| First two nodes of the parcel trace, repeated CLI reads, P95 | 867.1 ms | 11.4 ms |
| Latest 20 failed runs, repeated CLI reads, P95 | 865.2 ms | 21.8 ms |

At the final release, the parcel page fetched 1,531 bytes from MinIO, down from 44,276,273. The failed-runs page fetched 23,790 bytes, down from 8,624,878. [Stage E measurements](doc/benchmarks/stage-e-segment.json) · [Stage F measurements](doc/benchmarks/stage-f-segment.json)

During ingest, 24 query sets measured P95 of 23.1 ms for a complete two- or three-node trace, 13.4 ms for one run by ID and 21.6 ms for the latest 20 failures. In a separate test, each of 21 traces fetched the same first-page object bytes as stored history grew from 179,500 to 1,800,000 events (10.03×). [Scale measurements](doc/benchmarks/stage-f-scale.json) · [Reproduce the benchmark](#run-stage-f)

## Start the local stack

Install Docker with Compose v2 and BuildKit, Make, Python 3.11+, and curl 7.84+. From the repository root, run:

```sh
make up
```

This starts PostgreSQL and MinIO, provisions the `trajectory` bucket, builds one application image, and starts three Rust processes: ingest, writer, and query. Use `make infra-up` to start only the two backing services for host development. The startup check races two conditional creates, updates the winner using its ETag, tries a stale update and reads back the winning bytes. The MinIO image builds the pinned upstream release from source, so the first startup downloads and compiles Go dependencies. Subsequent starts reuse the image.

PostgreSQL uses database `trajectory` at `127.0.0.1:5432`. MinIO serves S3 at `http://127.0.0.1:9000`. Both use local credentials `trajectory` / `trajectory-local`. Set `POSTGRES_PORT` or `MINIO_PORT` to override the host port. Run `make down` to stop the stack and retain both data volumes.

## Run the Stage B demo

From the Git root, send the parcel batch and an OTLP trace through the CLI in the running query container:

```sh
suite=crates/trajectory-conformance
python3 -c 'import json, sys; b=json.load(sys.stdin)["batches"]["B42"]; print(json.dumps({"batch_token":"B42", **b}))' \
  < "$suite/fixtures/parcel.json" | docker compose exec -T query trajectory send native -
docker compose exec -T query trajectory send otlp-json - < "$suite/fixtures/otlp.json"
```

Native ingest returns the first ordinal and event count for the batch. The OTLP endpoint returns the standard empty success response; it also accepts `application/x-protobuf` and gzip. The ingest port defaults to 4318, Flight SQL to 50051. Both require a bearer token (`trajectory-local` by default). Set `TRAJECTORY_API_TOKEN` before `make up` to override it.

The writer polls once a second. After its first publication, run:

```sh
docker compose exec -T query trajectory failed --start 2026-11-20T00:00:00Z --end 2026-11-21T00:00:00Z
docker compose exec -T query trajectory trace tr7 --page-size 1
docker compose exec -T query trajectory sql "SELECT run_id, status, failed_attempts FROM trajectory.runs"
```

The failed-runs query binds project and UTC timestamps and returns up to 20 rows. The sample OTLP span fails. The parcel root succeeds and has two tool attempts. Pass the returned `next_cursor` to `trajectory trace tr7 --cursor TOKEN` to continue at the same release. Query results include the release ID. Pin a later read with `AT RELEASE 'R1' SELECT …` or `trajectory trace tr7 --release R1`.

### What gets published

Ingest writes the original request bytes to an immutable MinIO segment, then commits its token, digest, partition, incarnation, and sequence in PostgreSQL. Native retries use the original request bytes. The two partitions each start at batch 1. PostgreSQL stores the next batch exclusive for each partition in the release.

The Stage F writer resumes at the previous release’s input cut, appends new rows to `raw_receipts`, and updates changed rows in `events`, `runs`, and `trace_edges`. It retains the highest event revision per source namespace, trace ID, and event ID. SQL and GetTrace expose a run’s revision as the release number that first recorded or last changed its winning facts. A duplicate delivery under a new batch token adds raw receipts and preserves the run revision. Reusing a token with different request bytes returns HTTP 409.

Each release publishes the four base tables and `tool_errors_per_5m` in one catalog transaction. The aggregate counts completed tool attempts with status `error` or `timeout` by project and five-minute UTC window, using the completion time. A window containing only successful completions has count zero. The writer compares attempt contributions with the previous sealed release, recalculates the affected windows, and carries forward other counts. If the contributions are identical, both releases reference the same aggregate table version. A four-table Stage B release can still be queried by ID. The upgraded writer records initial run revisions and publishes the five-table schema on its next pass.

Readers resolve one catalog manifest per statement or trace cursor. A fenced writer or stale predecessor cannot move the release head. This implementation targets the single-project demo workload.

## Check the Rust workspace

The crates in `crates/` follow the [framework's ownership table](doc/Agent_Trajectory_Framework_v0.13.md#9-rust-workspace-and-ownership). Use Rust 1.96+, a C/C++ toolchain, CMake, pkg-config, OpenSSL development headers, and protoc. CI builds with the committed lockfile.

```sh
cargo build --workspace --locked
make test
make check-memwal
```

The last command checks that `ShardWriter` and `WalTailer` are accessible through the published Lance 14.0.3 API and checks Arrow record batch compatibility with DataFusion. The workspace uses Arrow Array 58.4.0 and DataFusion 54.1.0 from the [Lance release lockfile](https://github.com/lance-format/lance/blob/v14.0.3/Cargo.lock).

With Lance cloned alongside this repository, inspect the exact exports with `git -C ../lance show v14.0.3:rust/lance/src/dataset/mem_wal.rs`.

## Verify Stage B

Run `make infra-up && make test-stage-b` with the Rust prerequisites above. The tests create isolated PostgreSQL schemas, start the real ingest and Flight servers on loopback, run the writer in a separate process, and compare CLI results with the Stage A oracle. They check publication fencing, native and OTLP receipts, parameter binding, release pinning, and pagination across a newer publication. Sealed test objects remain in the development bucket.

For host processes, configure `DATABASE_URL`, `AWS_ENDPOINT_URL`, and `TRAJECTORY_BUCKET` if the local defaults differ. The CLI accepts `TRAJECTORY_INGEST_URL` and `TRAJECTORY_FLIGHT_URL`. Host builds can invoke `target/debug/trajectory-writer --once` to claim and publish one snapshot.

## Verify Stage C

Run `make infra-up && make test-stage-c` for exit checks E1–E6 on the segment journal. The suite sends native retries and corrections, then kills and restarts real ingest or writer processes 20 times at each of four boundaries. It compares acknowledged receipt positions and evidence digests with the producer ledger, reads all five tables during publication, and checks pinned SQL and GetTrace results against the fixture oracle. The writer supersedes interrupted staging intents on its next claim. A restart after publication preserves the committed release. To reproduce a single crash with the instrumented binaries, run `python3 crates/trajectory-conformance/tests/stage_c.py --point after-staging --repetitions 1`.

To inspect a window in the running stack, substitute the release ID returned by the CLI.

```sh
docker compose exec -T query trajectory sql "AT RELEASE 'R2' SELECT project_id, window_start, error_count FROM tool_errors_per_5m ORDER BY window_start"
```

## Verify Stage D

Run `make infra-up && make test-stage-d` to reproduce the MemWAL position trial against MinIO. On Lance 14.0.3, independent readers recovered every test request. Grouped and separate writes returned identical batch ranges for different physical WAL locations. The plan’s step 12 stop rule applied, and the segment journal remains the default. [Stage D results and E7 decision](doc/Agent_Trajectory_MemWAL_Trial_v0.1.md)

## Run the Stage E benchmark

The scored segment-journal run offers 1,000 events/s for 30 minutes and then drains the writer. Use a fresh database and a fresh MinIO data directory. The infrastructure target bind-mounts both under `STAGE_E_DIR`. The benchmark starts its own application processes on loopback. It needs the host build prerequisites and `psql`. The MinIO container runs as UID 1000 and needs write access to its data directory.

```sh
export STAGE_E_DIR="$(mktemp -d /mnt/nvme0n1/agent-trace-step15.XXXXXXXX)"
export POSTGRES_PORT=28432 MINIO_PORT=28433
export DATABASE_URL="postgres://trajectory:trajectory-local@127.0.0.1:$POSTGRES_PORT/trajectory"
export AWS_ENDPOINT_URL="http://127.0.0.1:$MINIO_PORT"
export STAGE_E_MINIO_VERSION=RELEASE.2025-10-15T17-29-55Z
export TOKIO_WORKER_THREADS=4 MALLOC_ARENA_MAX=4
make stage-e-infra
make bench-stage-e
```

For a smoke run, set `STAGE_E_SECONDS=4` in a fresh benchmark directory. The producer ledger, process logs, query samples and `results.json` are under `$STAGE_E_DIR/measurement`. To repeat just the readback and query measurements, run `python3 crates/trajectory-conformance/tests/stage_e.py --collect --output "$STAGE_E_DIR/measurement"` with the same environment and backing services. Stop the infrastructure with `docker compose -p trajectory-stage-e -f compose.yaml -f dev/compose.stage-e.yaml down`. [Stage E measurements and decision record](doc/Agent_Trajectory_Stage_E_Review_v0.1.md)

## Run Stage F

Stage F keeps immutable Lance versions for SQL and stores ordered trace-node and failed-run pages in MinIO. PostgreSQL publishes each page directory in the same transaction as its table versions and input cut. The writer restores its trace-membership and window-count hints from the pinned tables after restart. The first publication after a legacy release bootstraps the directory. Older releases remain readable through the SQL path. The prepared failed-runs query and the two keyed CLI commands use the directory. General SQL reads the pinned Lance tables.

- `trajectory run tr7 p7 --source native --release R2` reads a run by its scoped identity.
- `make test-stage-f` tests late corrections, tied top-20 ordering, multi-page traces, stale retries and upgrades against the local stack.
- To qualify a fresh build, use the Stage E environment and infrastructure commands above, then run `make bench-stage-f` with the default 1,800-second workload. The command samples investigations during minutes 13–17, reconciles every event, repeats the original page measurements after the load, and reads the same traces at two pinned history sizes. It writes `results.json`, `stage-f-scale.json` and the underlying samples to the measurement directory. The short CI fixture exercises correctness separately.

The Stage F qualification record describes the workload, measurement boundaries and local results. [Stage F qualification](doc/Agent_Trajectory_Stage_F_Qualification_v0.1.md)

## Run Stage G

Run `make infra-up test-stage-g` for the scoped service fixtures and the pinned MemWAL probe. Run `make bench-stage-g` with the fresh Stage E benchmark environment for the signed-bucket, payload and 30-minute journal measurements. The scored report is written to `doc/benchmarks/stage-g-qualification.json`.

Each ingest/writer pair uses a distinct PostgreSQL catalog (a database or a schema selected by its connection URL) and `TRAJECTORY_SCOPE=tenant/project`. Existing deployments default to `default/trajectory`. To enable the HTTP investigation gateway on the query service, set `TRAJECTORY_HTTP_ADDR` to a listening address. `TRAJECTORY_PROJECTS_FILE` maps additional scope names to their catalog connection URLs. All configured projects use the deployment's object-store settings.

With `TRAJECTORY_POLICY_FILE`, bearer-token SHA-256 hex digests map to project grants. Each grant accepts `paths` (arrays of JSON path components), `hidden_runs` (run IDs), `write` and `manage`. Changes take effect on the next request. This mode requires a separate explicit `TRAJECTORY_SQL_OPERATOR_TOKEN` for unrestricted Flight SQL on the primary project. Use a distinct operator credential for each project.

Send JSON requests to `POST /v1/investigate/{list,search,cost,payload,payload-admin}`. For example, search accepts `{"scope":"acme/red","release":1,"path":["output"],"literal":"error"}`. List accepts `{"size":20}` or a signed continuation cursor. Native events accept a JSON-encoded `document` string and an exact cost expressed as integer `cost_units`, `cost_scale`, and `cost_currency`. The sealed SQL table `latency_per_5m` exposes bucket populations and nanosecond quantiles.

`POST /v1/payload-batches` accepts a one-event native batch, a descriptor with subject, policy, kind and storage mode, and a base64-encoded body. The journal stores the manifest reference and the original request digest. Compaction changes the physical range mapping under the domain lock. Erasure destroys the domain key and purges its packs. Restore the current suppression ledger and key custody before exposing a restored catalog. The [public fixture](crates/trajectory-conformance/tests/stage_g.py) includes requests for both storage modes.

## Run Stage H

Run `make test-stage-h` to compare scoped witness queries against an independent membership scan. Send `entity` (`run`, `trace` or `thread`), `scope`, an optional release number, and an array of clauses to `POST /v1/investigate/witness`. Each clause has a membership scope (`self`, `root`, `trace` or `thread`) and typed equality predicates. For each matching entity the response identifies the first authorized witness in scoped ID order for each clause. The [witness fixture](crates/trajectory-conformance/tests/stage_h.py) exercises sibling matches and corrections.

## Run Stage I

`make test-stage-i` scores the pairwise false-group and missed-group rates on labeled traces. `POST /v1/investigate/groups` accepts a project scope, an optional release number and a method (`structural` or `embedding`). The versioned local text model hashes word unigrams and bigrams into 384 dimensions. The structural method also compares three rounds of directed Weisfeiler–Lehman refinement over visible run, parent, attempt and retry edges. The response includes group IDs, counts, supporting runs and the model versions.

## Run Stage J

On Linux with BTF, tracefs and Docker access, run `make test-stage-j`. The fixture launches a dedicated bpftrace runner with BPF and perf capabilities, checks overlapping child processes against an independent ledger, and verifies their parent in the sealed trace. It times the first positive receive on the nominated socket FD. The SDK supplies the first-token observation.

For an opted-in job, use `python3 tools/capture/collect.py --trace TRACE --parent-span RUN --ingest URL --output report.json -- COMMAND ...` on a probe-capable runner. Set the project write credential in `TRAJECTORY_API_TOKEN`. Use `--recv-fd FD` for socket timing, and `--uid` and `--gid` for the launched workload when running a privileged collector. The collector gates the target before exec, filters kernel observations to that process tree, and sends process metadata through native admission.

## Run Stage K

Run `make test-stage-k` for MCP initialization, tool discovery, pinned replay after restart, divergent arguments, erasure, and revocation. Record a terminal tool event at the managed payload endpoint with `descriptor.kind = "tool_result"` and `recorded_call = {"id":"call-id","arguments":{...}}`. Admission writes the canonical argument digest, attempt identity and governed result reference.

The stateless MCP endpoint is `POST /mcp` on the HTTP query listener. Call `mcp_spawn_replay_sandbox` to pin a scoped trace and `replay_tool_call` to resolve its recorded bytes. Direct HTTP clients can use `/v1/investigate/replay-session` and `/v1/investigate/replay-response`. Both surfaces recheck current permissions and payload suppression. Set `TRAJECTORY_MCP_ORIGIN` to the exact allowed browser origin when a browser calls MCP. [MCP Streamable HTTP specification](https://modelcontextprotocol.io/specification/2025-03-26/basic/transports)

## Run Stage L

Open the trace viewer at `http://127.0.0.1:4319/viewer` with the Compose application running. Enter a scope, trace ID, optional release number and reader token. Follow pages, inspect a run or attempt, filter the tree and use Ctrl-wheel to adjust row spacing. Each continuation checks the reader's current policy at the original release.

For host development, install the `wasm32-unknown-unknown` Rust target and run `make viewer-wasm`. The query service reads the resulting module from the build directory or `TRAJECTORY_VIEWER_WASM`. `POST /v1/trace/arrow` returns an Arrow IPC stream, the selected `x-release`, and an optional encrypted `x-next-cursor`. The WASM module decodes the record batches and computes node depth and filter selections. Run `make test-stage-l` with Chrome and Node 22+ for the real-browser fixture. Set `CHROME` to select a browser executable.

## Run the local qualification suite

Stage N runs the A–L regressions and nine blueprint fixtures (E21–E29) on the same candidate. Each blueprint also has a standalone smoke target, from `make smoke-e21` through `make smoke-e29`. [Stage N requirements](doc/Agent_Trajectory_MVP_Implementation_Plan_v0.5.md#stage-n--integrated-smoke-tests-and-benchmarks)

Run these targets from a Docker-enabled shell with a host PostgreSQL client, the Stage J probe capabilities and the Stage L browser toolchain.

```sh
make smoke-mvp
make benchmark-manifest
```

Each phase creates an isolated PostgreSQL and MinIO deployment on loopback ports. Set `MVP_RUN_DIR` to choose a disk for the raw producer ledgers, database, object store, process logs and checksums. The default is `~/.local/state/agent-trace/mvp`. The smoke suite checks the four-second segment load, crash recovery, a two-tenant open-loop rehearsal and every blueprint through the public services or browser. `make benchmark-manifest` prints the frozen profile. After smoke passes, `make bench-mvp-local` runs the scored workloads for that candidate, including the 30-minute segment load and the 100,000-span viewer. The v0.5 reports are `doc/benchmarks/mvp-v0.5-local-qualification.json` and `doc/benchmarks/stage-g-v0.5-qualification.json`. Independent NVMe node-and-disk loss requires three disposable hosts and a `TRAJECTORY_NVME_TRIAL` manifest. The renderer frame-rate gate requires an identified physical GPU.

| Blueprint | How to select the implementation |
| --- | --- |
| Replicated journal | Run three `trajectory-wal-replica` processes, each with its own `TRAJECTORY_WAL_DIR` and `TRAJECTORY_WAL_LISTEN`. Set `TRAJECTORY_JOURNAL=nvme`, the comma-separated `TRAJECTORY_WAL_REPLICAS` URLs and a shared `TRAJECTORY_WAL_TOKEN`. |
| Tiered identity filters | Set `TRAJECTORY_IDENTITY=tiered` on ingestion. |
| Live Arrow reads | Set `TRAJECTORY_HOT_ARENA=on` on the query service. Select `LIVE` or a returned live cut with the Flight client. |
| JSON residual and lexical sidecar | Search uses the SIMD path by default. Select `exhaustive` for the scalar comparator. Set `TRAJECTORY_LEXICAL_SIDECAR=on` on the writer and query service for indexed searches. |
| DataFusion query operators | Set `TRAJECTORY_PHYSICAL_OPERATORS=on` or select `physical` on a list or witness request. |
| Indexed failure groups | Set `TRAJECTORY_GROUP_INDEX_DIR` and request `"index":"hnsw"` on the groups endpoint. |
| Aya process and TLS capture | Use `tools/capture/collect.py --engine aya --tls-profile PROFILE` on the probe-capable worker. TLS probes time read boundaries. Add `--sse-stdout` for a client that emits an SSE stream on stdout to time its first complete content delta. |
| Instanced viewer | Open `/viewer?renderer=webgl2` or `/viewer?renderer=webgpu` in a compatible browser. |

A distributed producer takes an absolute UTC start in Unix nanoseconds, a tenant-scoped ingress URL, shard index/count, seed, duration and offered event rate. Each invocation writes its own ledger. Run `python3 crates/trajectory-conformance/tools/load_driver.py produce --help` for the flags and `audit --help` for the receipt and logical-byte census. Use `python3 crates/trajectory-conformance/tools/verify_load.py --help` for the bounded-memory, pinned Flight verifier. It reads the audit database and reconciles each partition in bounded batch ranges. The rehearsal compares independently queried Flight rows to producer records, checks the latest 50 traces, the first Arrow page and up to 20 indexed failures at the pinned release. A writer can compact a project by issuing `trajectory-writer --compact` against its catalog and object store.

## Generate inputs and expected results

```sh
suite=crates/trajectory-conformance
python3 "$suite/tools/generate.py" --seed 42 --traces 8 > /tmp/trajectory-input.json
python3 "$suite/tools/expected.py" /tmp/trajectory-input.json > /tmp/trajectory-expected.json
```

Set `--traces 0` for the fixed parcel case alone. The expected-answer script reads only the input and computes runs, trace trees, and five-minute tool error counts at each release. In R42 the root succeeds, attempt `a1` is open, and its retry `a2` succeeds. In R43 the late timeout `e17` closes `a1`. The error count for 10:00 UTC goes from zero to one.

For native HTTP replay, supply the batch endpoint once it is running. The producer appends the full batch before sending, then records the returned JSON receipt, an HTTP error, or an unknown outcome for each attempt. `TRAJECTORY_API_TOKEN` supplies the bearer token when needed.

```sh
python3 "$suite/tools/producer.py" /tmp/trajectory-input.json \
  --endpoint "$TRAJECTORY_BATCH_URL" --ledger /tmp/trajectory-producer.jsonl
```
