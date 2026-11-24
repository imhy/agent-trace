# Agent Trace

This repository contains the Stage A development workspace for the Agent Trajectory MVP. @Sergio approved the [goal and scope](doc/Agent_Trajectory_MVP_Implementation_Plan_v0.1.md#goal-and-decisions) and the [demo and exit checks](doc/Agent_Trajectory_MVP_Implementation_Plan_v0.1.md#demo-script-and-exit-checks). Stage B introduces the ingest, projection, and query services.

## Start the local stack

Install Docker with Compose v2 and BuildKit, Make, Python 3.11+, and curl 7.84+. From the repository root, run:

```sh
make up
```

This starts PostgreSQL and MinIO, waits for readiness, and provisions the `trajectory` bucket. The startup check races two conditional creates, updates the winner using its ETag, tries a stale update and reads back the winning bytes. The MinIO image builds the pinned upstream release from source, so the first startup downloads and compiles Go dependencies. Subsequent starts reuse the image.

PostgreSQL uses database `trajectory` at `127.0.0.1:5432`. MinIO serves S3 at `http://127.0.0.1:9000`. Both use local credentials `trajectory` / `trajectory-local`. Set `POSTGRES_PORT` or `MINIO_PORT` to override the host port. Run `make down` to stop the stack and retain both data volumes.

## Check the Rust workspace

The crates in `crates/` follow the [framework's ownership table](doc/Agent_Trajectory_Framework_v0.12.md#9-rust-workspace-and-ownership). Use Rust 1.96+, a C/C++ toolchain, CMake, pkg-config, OpenSSL development headers, and protoc. CI builds with the committed lockfile.

```sh
cargo build --workspace --locked
make test
make check-memwal
```

The last command checks that `ShardWriter` and `WalTailer` are accessible through the published Lance 14.0.3 API and checks Arrow record batch compatibility with DataFusion. The workspace uses Arrow Array 58.4.0 and DataFusion 54.1.0 from the [Lance release lockfile](https://github.com/lance-format/lance/blob/v14.0.3/Cargo.lock). The Stage D trial will exercise durability and fencing.

With Lance cloned alongside this repository, inspect the exact exports with `git -C ../lance show v14.0.3:rust/lance/src/dataset/mem_wal.rs`.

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
