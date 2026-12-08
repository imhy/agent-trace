# Stage E · Segment journal measurements and decision

**Step 16 approved on 8 December 2026.** The plan owner approved the segment journal as the MVP default. Step 15 recovered every acknowledged event after restart. Its P95 publication delay exceeded the 5 s F1 target, prompting the incremental projection work in Stage F. The MemWAL fencing and comparison steps remain conditional on a recoverable per-request position.

## Incremental publication on 7–8 December 2026

The Stage N candidate `c2020f8` repeated the 30-minute segment workload with Lance `cca04891d` and unoptimized services. It reconciled 18,000 receipts and all 1,800,000 events at R832 after the ingest restart. Durable ACK was 11.098 ms at P50, 15.949 ms at P95 and 19.054 ms at P99. ACK to first visible run was 3.203 s, 5.168 s and 18.672 s at those percentiles. Of the 18,000 batches, 17,018 became visible within five seconds. The 5 s P95 freshness target remains open on this build. [Segment load, host and artifact hashes](benchmarks/stage-e-segment-c2020f8.json)

## Scored run on 24 November 2026

The load ran from 12:35:58 to 13:05:58 UTC. All 18,000 requests received durable receipts within the 30-minute window, covering 1,800,000 events at 1,000 events/s. The ingest restart took 104.6 ms. Request `load-9000` lost its connection and obtained a 100-event receipt on retry.

| Across 18,000 receipts | P50 | P95 | P99 |
| --- | ---: | ---: | ---: |
| Durable ingest ACK | 13.781 ms | 14.999 ms | 16.810 ms |
| ACK to first committed run | 151.464 s | 337.890 s | 379.567 s |

Only 195 of 18,000 batches (1.08%) were visible within five seconds. The final release, `R48`, committed 281.788 s after the load ended. Readback matched all 1,800,000 event identities, their ordinals and their receipt coordinates. Five sampled runs first appeared at the release predicted by the catalog.

| Query at R48 | First | Repeated P50 | Repeated P95 | Repeated P99 | Object bytes per call |
| --- | ---: | ---: | ---: | ---: | ---: |
| Latest 20 failed runs | 969.1 ms | 775.4 ms | 865.2 ms | 866.3 ms | 8,624,878 |
| First two nodes of trace `tr7` | 841.8 ms | 828.6 ms | 867.1 ms | 873.7 ms | 44,276,273 |

Each failed-runs call issued 23 GET and 15 HEAD requests. Each trace page issued 46 GET and 5 HEAD requests. The byte counts were identical across all 21 observations of each page.

| Catalog activity during the load | Count | Per second |
| --- | ---: | ---: |
| Receipt registrations | 18,000 | 10.0000 |
| Release publications | 44 | 0.0244 |
| All transactions committed in this database, including reads | 36,488 | 20.2711 |

Two active partitions receiving five batches/s each account for the 10 receipt registrations/s. The framework estimates up to 256 registrations/s for 64 populated partitions on a 250 ms timer. This single-instance run measures the MVP load. HA capacity and the other commit classes still require their own workload tests. [Framework catalog write budget](Agent_Trajectory_Framework_v0.13.md#ledger-placement-and-the-control-plane-write-budget)

The host was an AMD Ryzen 7 3700X (8 cores, 16 threads) with 31.3 GiB RAM and a Samsung 990 PRO 1 TB mounted as ext4 on `/dev/nvme0n1`. The run used PostgreSQL 16.15, MinIO `RELEASE.2025-10-15T17-29-55Z`, Rust 1.96.0, Lance 14.0.3, DataFusion 54.1.0 and Arrow 58.4.0. The result includes executable hashes, the lockfile digest and checksums for the raw ledger and samples. [Machine-readable measurements](benchmarks/stage-e-segment.json) · [Reproduction commands](../README.md#run-the-stage-e-benchmark)

## Measurement protocol

Step 15 uses the segment journal selected by the Stage D stop rule. The native parcel retry, OTLP ingest, failed-runs query, trace page and late timeout run before the timed load. The scored fixture uses seed 42 and the Stage A four-event trace generator. Each trace has one root and one tool attempt. Start times advance by 4 ms of event time. The producer packs 25 complete traces per request and alternates the two partitions. It schedules one request every 100 ms for 1,800 seconds. The writer uses its normal full-prefix projection and one-second delay after each pass. [Stage E workload and review criteria](Agent_Trajectory_MVP_Implementation_Plan_v0.5.md#stage-e--measure-and-decide)

The producer fsyncs each request body and digest before sending, and records the actual receipt after HTTP success. Halfway through the load, the harness sends SIGKILL to its own ingest process, starts a replacement, and retries any uncertain request with the same bytes. At the final pinned release, it compares every submitted trace ID and event ID at its expected ordinal, receipt position and evidence digest with Flight SQL. Raw load data and process logs stay on the benchmark drive.

| Metric | Measurement boundary |
| --- | --- |
| ACK | First HTTP attempt through the client-observed durable receipt, including any retries. The launch-delay metric separately measures lateness relative to the open-loop schedule. |
| ACK to visible run | Client receipt time to PostgreSQL commit time of the first release with an exclusive input cut beyond that receipt. Both clocks are on the same host. A release already visible when its ACK arrives contributes zero delay. Five batch positions are cross-checked by querying their run at the selected and preceding releases. |
| Query latency | CLI launch through complete output, using direct Flight connections and a pinned final release. One first observation per query is reported separately, followed by 20 observations per query in alternating order. The failed-runs page returns the latest 20 failures in the generated input-time window. The trace page returns the first two nodes of the parcel trace and its cursor. |
| Storage bytes per query | A separate pass repeats the same page requests through a fresh query process. A loopback meter counts actual S3 response body bytes, including metadata and ranged GETs. HEAD responses and HTTP headers contribute zero bytes. |
| Catalog commits | Count receipt and release rows by transaction commit timestamp within the load window. Also sample the database-wide PostgreSQL transaction counter around the load. That counter includes read-only and observer transactions. |

Percentiles use nearest rank. The services ran natively on one Linux workstation with a development build and the normal page cache. PostgreSQL, MinIO and the producer ledger used the same NVMe. A separate 4,000-event pilot shared the host during the early part of the scored load. The raw query samples record the first observation as well as the repeated reads.

## Journal selection

Keep the segment journal as the MVP default. The pinned Lance 14.0.3 MemWAL API could not associate a durable request with its physical entry across different flush groupings, so the Stage D stop rule ended the trial on 24 November 2026. E8 has segment measurements only. Reopen the journal trial when a writer can return a durable per-request position that an independent reader can verify across restart. [Stage D evidence](Agent_Trajectory_MemWAL_Trial_v0.1.md)

The framework gives P0S a candidate three-to-five-week window after P0 for journal, fencing and scan trials. The MVP reached its journal fallback decision at the step 12 capability check. The 30-minute load measures the selected journal. The broader P0S trials and their elapsed time are outside this measurement. [Framework delivery baseline](Agent_Trajectory_Framework_v0.13.md#delivery-baseline-relative-to-p0s-exit)

## Freshness and next stage

The F1 candidate requires P95 ACK to committed run within 5 s. This run took 337.890 s at P95. The current writer rereads both journal partitions from their first batch and rebuilds all four primary tables for every release. The interval from R46 to R47 alone was 195 s. [Framework freshness tiers](Agent_Trajectory_Framework_v0.13.md#freshness-ladder-by-profile) · [Writer implementation](../crates/trajectory-writer/src/lib.rs)

Prioritize incremental projection on the segment journal. Process the new batch ranges, preserve revision handling and atomic publication, then repeat this seeded load and the Stage C crash checks. Follow with external blob upload and catalog failover to finish G1.
