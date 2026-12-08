# Stage F · Local qualification

## Qualification on `d57cf9f`

The segment journal sustained 1,000 events/s for 30 minutes. The producer ledger matched all 18,000 receipts and 1.8 million events at R1777. P95 durable acknowledgment was 6.859 ms and P95 acknowledgment to visibility was 1.361 s against a 5 s target. During publication, whole-tree and failed-page reads had medians of 22.052 and 22.646 ms against limits of 75 and 65 ms. [Load, binary hashes and ledger digests](benchmarks/stage-e-segment-d57cf9f.json)

With Lance `a5019f151`, every one of the 21 matched point lookups returned the expected release and scoped run. Cold P95 planning used 2 requests at R181 and 3 at R1777 over 10.050× history. Warm planning issued zero storage requests at both cuts. The catalog contained zero application-owned index pages. For ordered failed pages, cold P95 bytes grew 1.172× over 10× history. Both I02 and I03 passed. [Matched point reads and plans](benchmarks/stage-f-scale-d57cf9f.json) · [Ordered pages and plans](benchmarks/stage-f-ordered-d57cf9f.json)

## Qualification on `eaca3dc`

With Lance `a5019f151`, the 30-minute segment load reconciled all 18,000 receipts and 1.8 million events at R1776. P95 durable ACK was 6.837 ms and P95 ACK to visibility was 1.358 s. Concurrent whole-tree and failed-page reads had medians of 21.897 and 24.460 ms against targets of 75 and 65 ms. [Load, binary hashes and ledger digests](benchmarks/stage-e-segment-eaca3dc.json)

Across 21 matched traces and 10.045× history, cold P95 point planning used two storage requests at R181 and three at R1776. P95 planning time grew from 25.180 to 32.044 ms. Warm planning issued zero storage requests at either cut. First-page P95 bytes grew 1.204×, and the catalog contained zero application-owned index pages. The ordered failed-page trial used 1.156× cold P95 bytes over 10× history. I02 and I03 both met their 2× limits. [Matched trace reads and point plans](benchmarks/stage-f-scale-eaca3dc.json) · [Ordered page samples and plans](benchmarks/stage-f-ordered-eaca3dc.json)

## Indexed publication on 8 December 2026

Agent Trace `8c14e50` with Lance `4bb02e1a3` sustained 1,000 events/s for 30 minutes. After restarting ingest, the independent ledger reconciled 18,000 receipts and all 1,800,000 events at R1777. Durable ACK was 7.100 ms at P95. ACK to visibility was 1.360 s at P95 against the five-second target. Of the 18,000 batches, 17,892 became visible within five seconds. [Load, binary hashes and ledger digests](benchmarks/stage-e-segment-8c14e50.json)

Across 24 reads pinned during publication, the whole-tree median was 22.932 ms against 75 ms and the failed-page median was 22.966 ms against 65 ms. A separate trial followed 21 identical traces at R181 and R1777. At 10.050× history, P95 first-page bytes grew 1.210×. The catalog contained zero application-owned index pages. Cold point-planning requests rose from two to six, leaving I02 open. The matched failed-page workload for I03 used 1.145× cold P95 bytes at 10× history. [Matched trace reads and point plans](benchmarks/stage-f-scale-8c14e50.json) · [Ordered page plans and samples](benchmarks/stage-f-ordered-8c14e50.json)

With Lance `a5019f151`, a replay of those same 21 point lookups matched the producer ledger at both cuts. At R1777 the 272,310-byte manifest took one HEAD and two nonoverlapping GETs. Cold P95 planning requests grew from two to three (1.5×), and cold P95 planning time grew from 97.766 to 133.970 ms (1.370×). Warm planning issued zero storage requests at either cut. These measurements use the unoptimized development gateway. [Retained object ranges, plans and lookup samples](benchmarks/stage-f-point-eaca3dc.json)

## Results on 24 November 2026

The segment journal sustained 1,000 events/s for 30 minutes. All 18,000 batches received a durable receipt within the load window. The final release matched all 1,800,000 event identities, ordinals, receipt coordinates and evidence digests. All batches became visible within 2.025 s. The F1 target was 5 s at P95. At the midpoint, ingest restarted in 104.5 ms and request `load-9000` succeeded on retry. [Load, catalog and page measurements](benchmarks/stage-f-segment.json)

| Measurement | Stage E | Stage F |
| --- | ---: | ---: |
| P95 durable ingest ACK | 14.999 ms | 16.824 ms |
| P95 ACK to first committed run | 337.890 s | 1.822 s |
| Final publication after load end | 281.788 s | 0.538 s |
| Latest 20 failed runs, repeated P95 | 865.230 ms | 21.790 ms |
| Latest 20 failed runs, object bytes per call | 8,624,878 | 23,790 |
| First two nodes of parcel trace, repeated P95 | 867.062 ms | 11.436 ms |
| First two nodes of parcel trace, object bytes per call | 44,276,273 | 1,531 |

The writer published 1,242 releases during the load (0.690/s) and drained at `R1245`. Receipt registrations held at 10/s. Across all releases the two packed indexes used 400,539,562 object bytes. PostgreSQL stored 9,305 page descriptors in 13,123,584 bytes including their indexes. Repeated calls fetched the failed page in one ranged GET and the parcel page in two. [Stage E baseline](benchmarks/stage-e-segment.json) · [Stage F history and index measurements](benchmarks/stage-f-scale.json)

| CLI operation | Median target | Final release P50 / P95 | During load P50 / P95 |
| --- | ---: | ---: | ---: |
| Complete trace tree | 75 ms | 12.355 / 14.881 ms | 13.783 / 23.080 ms |
| Single run by ID | 55 ms | 12.325 / 13.101 ms | 12.039 / 13.375 ms |
| Latest 20 failed runs | 65 ms | 17.507 / 21.790 ms | 18.217 / 21.600 ms |

Between `R130` (179,500 load events) and `R1245` (1,800,000), history grew 10.03×. Every one of the 21 matched traces fetched the same object bytes at both cuts. The P95 ratio was 1.00× against a 2× limit. First-page P95 latency rose from 12.605 to 13.726 ms. All 24 concurrent query sets returned the expected trace and run. Their ordered failures matched the independent producer ledger at each recorded release. Phrase search and paired SmithDB latency, durability and cost remain unmeasured. [Query distributions and paired byte ratios](benchmarks/stage-f-scale.json)

The crash suite passed 20 forced process kills at each of four boundaries, after object write, receipt commit, table staging and release publication. Readers observed complete releases, and recovery reconciled the receipts. The 301-node fixture also returned the same corrected tree through the index and the legacy SQL path, including nanosecond timestamps and cursor continuation. [Crash suite](../crates/trajectory-conformance/tests/stage_c.py) · [Stage F regression tests](../crates/trajectory-conformance/tests/stage_f.py)

## Publication and lookup

Each writer starts at the predecessor’s exclusive cut. It appends raw receipts, folds the new facts with winning facts from affected traces, and replaces changed rows by address in detached Lance versions. The catalog publishes the five table versions, directory pages and input cut together after checking the expected predecessor and writer generation. A cold writer restores trace membership and aggregate counters from the pinned tables. The first publication after an unindexed release rebuilds its directory and preserves existing run revisions. [Writer](../crates/trajectory-writer/src/lib.rs) · [Catalog](../crates/trajectory-catalog/src/lib.rs)

The writer packs trace nodes in key order and failures in descending start-time order. PostgreSQL holds one descriptor per object range. Each trace-page descriptor includes a 256-byte Bloom filter. The reader checks exact keys and revisions in the candidate pages. Removal entries suppress obsolete keys at newer releases. Trace cursors carry the release and last key returned. The failed-runs reader stops when the next range starts after the twentieth visible key. [Directory](../crates/trajectory-trace/src/directory.rs)

## Measurement protocol

Use the Stage E seed, producer, workload, midpoint ingest restart and ledger oracle on a fresh segment-journal database and MinIO bucket. Run the public queries through the development CLI. The Stage E P95 visibility target is 5 seconds at 1,000 events/s for 30 minutes. [Stage E baseline](Agent_Trajectory_Stage_E_Review_v0.1.md) · [Reproduction instructions](../README.md#run-stage-f)

An independent client issues 24 sets of full-tree, single-run and failed-runs queries during minutes 13–17. It pins each set to the current release, follows all trace cursors, and checks the failed IDs against producer receipts inside that release’s cut. After the writer drains, a separate run measures direct CLI latency. Another pass meters MinIO body bytes. SQL catalog reads and HTTP headers are outside the object-byte count.

The history test selects the latest release with at most one tenth of the final load and compares the same parcel trace and 20 seeded generated traces at both cuts. Each generated tree has two nodes and the parcel tree has three. Report the paired per-trace ratio of object bytes and require its P95 to stay within 2×. A separate correction fixture exercises a 301-node trace, old cursors, tied results and changes to status and time.

The scored workload used seed 42, two journal partitions and batches of 100 events. PostgreSQL, MinIO and the ledger shared an ext4 Samsung 990 PRO on `/dev/nvme0n1`. The Ryzen 7 3700X had 16 logical CPUs and 31.3 GiB of RAM. Both stages used the Cargo development profile and the normal OS page cache. A fresh gateway starts each metered pass. First-call and repeated latency are available separately. General SQL scans, high-correction workloads and cold-writer recovery have different costs from the indexed reads timed here.

For this run, the observer started as a separate process. The reproduction target launches it from the workload harness. Ingest and writer used the same binaries throughout. The query gateway received a cursor-compatibility update after the untimed demo and before the first scored read. The report records the hashes of the scored executables.

The local qualification covers these inputs on one host. The framework’s paired SmithDB trial also needs a common text corpus, equivalent phrase-search results, matched durability and independent environment runs. [Competitive protocol](Agent_Trajectory_Framework_v0.13.md#2-definition-of-better-than-langsmith)
