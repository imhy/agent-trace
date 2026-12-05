FROM ubuntu:24.04
RUN apt-get update && DEBIAN_FRONTEND=noninteractive apt-get install -y --no-install-recommends bpftrace python3 ca-certificates && rm -rf /var/lib/apt/lists/*
WORKDIR /workspace
