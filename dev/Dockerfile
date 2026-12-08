# syntax=docker/dockerfile:1
FROM rust:1.96-bookworm AS build
RUN apt-get update && apt-get install -y --no-install-recommends cmake protobuf-compiler libprotobuf-dev && rm -rf /var/lib/apt/lists/*
WORKDIR /src
COPY Cargo.toml Cargo.lock ./
COPY crates crates
COPY vendor/lance vendor/lance
COPY viewer viewer
RUN rustup target add wasm32-unknown-unknown && cargo build --manifest-path viewer/wasm/Cargo.toml --release --locked --target wasm32-unknown-unknown
RUN --mount=type=cache,target=/src/target --mount=type=cache,target=/usr/local/cargo/registry \
    cargo build --locked -j 4 -p trajectory-ingest -p trajectory-writer -p trajectory-query --bins && \
    mkdir /out && cp target/debug/trajectory-ingest target/debug/trajectory-writer target/debug/trajectory-query target/debug/trajectory /out/

FROM debian:bookworm-slim
RUN apt-get update && apt-get install -y --no-install-recommends ca-certificates libssl3 && rm -rf /var/lib/apt/lists/*
COPY --from=build /out/ /usr/local/bin/
COPY --from=build /src/viewer/wasm/target/wasm32-unknown-unknown/release/trajectory_viewer.wasm /usr/local/share/trajectory/viewer.wasm
ENV TRAJECTORY_VIEWER_WASM=/usr/local/share/trajectory/viewer.wasm
USER 65534:65534
