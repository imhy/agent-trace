"""Paired v0.5 workloads. Emit raw samples and boundaries for the Stage N report."""

import argparse
import hashlib
import json
import math
import os
from pathlib import Path
import random
import subprocess
import tempfile
import time
from contextlib import ExitStack, contextmanager
from unittest.mock import patch

from scoped_stack import OPERATOR, batch, event, scoped_stack
from stage_b import BIN, free_address, ready, service, sql_admin

PROFILE = {
    "seed": 42,
    "workers": 1,
    "batches": 512,
    "cases": 24,
    "journal_body_bytes": 4096,
    "duplicate_fraction": 0.5,
    "identity_segment_sizes": [16, 128],
    "identity_cold_pairs": 32,
    "spans_per_trace": 200,
    "arena_trace_page_size": 32,
    "arena_write_rounds": 3,
    "search_rows": 4096,
    "grants": [65536, 1048576, 16777216],
    "range_gaps": [0, 65536, 1048576],
    "history_sizes": [200, 2000],
    "embedding_sizes": [64, 256],
    "neighbors": 8,
    "recall_floor": 0.9,
    "extra_pair_rate_max": 0.0,
    "missed_pair_rate_max": 0.0,
    "tls_pairs": 5,
    "viewer_spans": 100000,
    "cache_states": ["cold query process", "warm repeated request"],
}
CHECKS = tuple("E" + str(i) for i in range(21, 30))


def elapsed(fn, *args, **kwargs):
    start = time.perf_counter_ns()
    result = fn(*args, **kwargs)
    return result, (time.perf_counter_ns() - start) / 1e6


def distribution(values):
    ordered = sorted(values)

    def percentile(p):
        return ordered[max(0, math.ceil(len(ordered) * p) - 1)]

    return {
        "n": len(values),
        "p50_ms": percentile(0.5),
        "p95_ms": percentile(0.95),
        "p99_ms": percentile(0.99),
        "samples_ms": values,
    }


def usage(proc):
    root = Path("/proc") / str(proc.pid)
    ticks = (root / "stat").read_text().rsplit(")", 1)[1].split()
    rss = next(
        line.split()[1]
        for line in (root / "status").read_text().splitlines()
        if line.startswith("VmHWM:")
    )
    return (int(ticks[11]) + int(ticks[12])) / os.sysconf("SC_CLK_TCK"), int(rss)


def measure(s, request, oracle, repeats, name):
    s.restart_query()
    before = usage(s.query)
    first, cold = elapsed(request)
    oracle(first)
    times = []
    for _ in range(repeats):
        answer, delay = elapsed(request)
        oracle(answer)
        times.append(delay)
    cpu, rss = usage(s.query)
    return {
        "variant": name,
        "cold_ms": cold,
        "warm": distribution(times),
        "server_cpu_s": cpu - before[0],
        "peak_service_kib": rss,
        "oracle_sha256": hashlib.sha256(
            json.dumps(oracle(first), sort_keys=True).encode()
        ).hexdigest(),
    }


@contextmanager
def local_replicas():
    """Only creates and faults replica directories owned by this disposable trial."""
    with tempfile.TemporaryDirectory() as tmp, ExitStack() as cleanup:
        addresses = [free_address() for _ in range(3)]
        folders = [Path(tmp) / str(i) for i in range(3)]
        nodes = []
        settings = {
            "TRAJECTORY_JOURNAL": "nvme",
            "TRAJECTORY_WAL_TOKEN": "bench-local",
            "TRAJECTORY_WAL_REPLICAS": ",".join("http://" + a for a in addresses),
        }
        for address, folder in zip(addresses, folders):
            folder.mkdir()
            env = dict(
                os.environ,
                **settings,
                TRAJECTORY_WAL_DIR=str(folder),
                TRAJECTORY_WAL_LISTEN=address,
            )
            proc = cleanup.enter_context(service("trajectory-wal-replica", env, folder))
            ready(proc, address)
            nodes.append(proc)
        yield settings, nodes, folders


def journal(p):
    rows = []
    external = None
    for backend in ["segment", "nvme"]:
        with ExitStack() as stack:
            settings = {"TRAJECTORY_JOURNAL": backend}
            if backend == "nvme":
                if config := os.environ.get("TRAJECTORY_NVME_TRIAL"):
                    from nvme_trial import Trial

                    external = Trial(config)
                    settings = external.settings
                else:
                    settings, nodes, folders = stack.enter_context(local_replicas())
            stack.enter_context(patch.dict(os.environ, settings))
            s = stack.enter_context(scoped_stack())
            acknowledged = []
            delays = []
            start = time.perf_counter()
            for i in range(p["batches"]):
                req = batch(
                    str(i),
                    [
                        event(
                            "w" + str(i),
                            document=json.dumps(
                                {"output": "a" * p["journal_body_bytes"]}
                            ),
                        )
                    ],
                )
                receipt, delay = elapsed(s.send, 0, req)
                assert receipt["batch_seq"] == i + 1
                acknowledged.append((req, receipt))
                delays.append(delay)
            admission_s = time.perf_counter() - start
            db = s.env[0]["DATABASE_URL"]
            bytes_registered = int(
                sql_admin(db, "SELECT COALESCE(sum(size_bytes),0) FROM segment")
            )
            recovery_start = time.perf_counter()
            if backend == "nvme":
                assert (
                    sql_admin(db, "SELECT count(*) FROM wal_decision WHERE archived")
                    == "0"
                )
                if external:
                    external.loss(
                        hashlib.sha256(
                            json.dumps(acknowledged, sort_keys=True).encode()
                        ).hexdigest()
                    )
                else:
                    nodes[0].terminate()
                    nodes[0].wait(timeout=10)
                    # These paths are created by this trial's TemporaryDirectory.
                    for path in folders[0].iterdir():
                        if path.is_file():
                            path.unlink()
                s.ingests[0].terminate()
                s.ingests[0].wait(timeout=10)
                new = s.processes.enter_context(
                    service("trajectory-ingest", s.env[0], s.path)
                )
                ready(new, s.env[0]["TRAJECTORY_INGEST_ADDR"])
            for req, receipt in acknowledged:
                assert s.send(0, req) == receipt
            _, visibility = elapsed(s.project)
            assert s.sql("SELECT count(*) AS n FROM runs") == [{"n": len(acknowledged)}]
            row = {
                "variant": backend,
                "ack": distribution(delays),
                "receipts": len(delays),
                "receipts_per_s": len(delays) / admission_s,
                "registered_bytes": bytes_registered,
                "post_admission_projection_ms": visibility,
                "retry_and_recovery_ms": (time.perf_counter() - recovery_start) * 1000,
            }
            if backend == "nvme":
                row["durable_frame_fsyncs"] = int(
                    sql_admin(db, "SELECT sum(cardinality(replicas)) FROM wal_decision")
                )
                if not external:
                    row["survivor_frame_bytes"] = sum(
                        path.stat().st_size
                        for folder in folders[1:]
                        for path in folder.iterdir()
                        if len(path.name) == 64
                    )
                subprocess.run(
                    [BIN / "trajectory-wal-archive", "0", str(len(delays) + 1)],
                    env=s.env[0],
                    stdout=subprocess.DEVNULL,
                    check=True,
                )
                assert sql_admin(
                    db, "SELECT count(*) FROM wal_decision WHERE archived"
                ) == str(len(delays))
                if external:
                    row["hardware_evidence"] = external.replacement()
                    subprocess.run(
                        [
                            BIN / "trajectory-wal-archive",
                            "0",
                            str(len(delays) + 1),
                            "--collect",
                        ],
                        env=s.env[0],
                        check=True,
                    )
                    assert sql_admin(
                        db, "SELECT count(*) FROM wal_decision WHERE collected"
                    ) == str(len(delays))
            rows.append(row)
    return {
        "variants": rows,
        "topology": "independent NVMe hosts"
        if external
        else "local three-process comparison on one filesystem",
        "source_targets_ms": {"p50": 500, "p99": 1175},
        "independent_nvme_loss": "verified"
        if external
        else "requires a separate deployment trial",
    }


def identity(p):
    from fact_identity_bench import compare

    return compare(p, distribution, usage)


def send_rows(s, rows):
    for start in range(0, len(rows), 128):
        s.send(0, batch("seed-" + str(start), rows[start : start + 128]))


def arena(p):
    from stage_e_report import distribution as percentiles
    from stage_f_live import full_tree

    with (
        patch.dict(os.environ, TRAJECTORY_HOT_ARENA="on", TRAJECTORY_ARENA_TRACE="1"),
        scoped_stack() as s,
    ):
        rows = [
            event(
                "s" + str(i),
                trace="active",
                cost_units=i,
                cost_currency="USD",
                cost_scale=0,
            )
            for i in range(p["spans_per_trace"])
        ]
        send_rows(s, rows)
        s.project()
        variants = []
        for label in ["R1", "LIVE"]:

            def read():
                return s.sql(
                    f"AT RELEASE '{label}' SELECT count(*) AS n,sum(cost_units) AS total FROM runs WHERE trace_id='active'"
                )

            def oracle(answer):
                n = len(rows)
                assert answer == [{"n": n, "total": n * (n - 1) // 2}]
                return answer

            variants.append(measure(s, read, oracle, p["cases"], label))
            env = dict(s.env[0], TRAJECTORY_API_TOKEN=OPERATOR)
            run, lookup = elapsed(
                subprocess.check_output,
                [BIN / "trajectory", "run", "active", "s0", "--release", label],
                env=env,
            )
            assert json.loads(run)["node"]["id"] == "s0"
            variants[-1]["single_run_cli_ms"] = lookup
            nodes, trace_ms = elapsed(full_tree, env, "active", label, p["arena_trace_page_size"])
            assert sorted(node["id"] for node in nodes) == sorted(row["run_id"] for row in rows)
            variants[-1]["trace_cli_ms"] = trace_ms
            variants[-1]["trace_nodes_verified"] = len(nodes)
            variants[-1]["arena_timings"] = [
                line
                for line in (s.path / "trajectory-query").read_text().splitlines()
                if line.startswith("arrow_arena")
            ]
            if label == "LIVE":
                named = [dict(field.split("=", 1) for field in line.split() if "=" in field)
                         for line in variants[-1]["arena_timings"] if " selection=trace " in line]
                assert named, "live trace reads must report their arena lookup and view construction"
                variants[-1]["named_trace_view"] = {
                    "spans": len(rows),
                    "lookup_ns": percentiles([int(sample["lookup_ns"]) for sample in named]),
                    "arrow_view_us": percentiles([int(sample["arrow_view_ns"]) / 1000 for sample in named]),
                    "session_with_views_us": percentiles([int(sample["materialize_ns"]) / 1000 for sample in named]),
                }
        result = {
            "variants": variants,
            "span_count": len(rows),
            "source_lookup_ns": 200,
            "source_materialization_us": 85,
        }
    if p["arena_write_rounds"]:
        from arena_profile import compare
        result["interleaved_resources"] = compare(rows, p["arena_write_rounds"], p["arena_trace_page_size"])
    return result


def search(p, index):
    n = p["search_rows"]
    keys = ["rareword", "mediumword", "frequentword"]
    docs = []
    for i in range(n):
        tokens = [
            key for key, frequency in zip(keys, [97, 11, 2]) if i % frequency == 0
        ]
        docs.append(
            json.dumps({"output": " ".join(tokens), "unrelated": "background " * 20})
        )
    with (
        patch.dict(os.environ, TRAJECTORY_LEXICAL_SIDECAR="on" if index else "off"),
        scoped_stack() as s,
    ):
        send_rows(s, [event("r" + str(i), document=doc) for i, doc in enumerate(docs)])
        _, build = elapsed(s.project)
        variants = []
        for literal in keys:
            expected = sorted(
                "r" + str(i)
                for i, doc in enumerate(docs)
                if literal in json.loads(doc)["output"]
            )

            def oracle(answer):
                ids = [r["run_id"] for r in answer["ids"]]
                assert ids == expected
                return ids

            settings = (
                [("scalar", {"exhaustive": True}), ("simd", {})]
                if not index
                else [("residual", {"index": "residual"})]
                + [("sidecar", {"byte_grant": grant, "range_gap": gap})
                   for grant in p["grants"] for gap in p["range_gaps"]]
            )
            for mode, opts in settings:
                q = {
                    "scope": s.scopes[0],
                    "path": ["output"],
                    "literal": literal,
                    **opts,
                }
                req = lambda: s.api("search", q)
                row = measure(s, req, oracle, p["cases"], mode)
                actual = req()
                if index:
                    from stage_e_meter import query_meter
                    endpoint = s.env[0].get("AWS_ENDPOINT_URL", "http://127.0.0.1:9000")
                    with query_meter(endpoint) as (proxy, snapshot), patch.dict(s.env[0], AWS_ENDPOINT_URL=proxy):
                        s.restart_query()
                        wire = {}
                        for cache in ("cold", "warm"):
                            before = snapshot()
                            measured = req()
                            oracle(measured)
                            after = snapshot()
                            wire[cache] = {k: after[k] - before[k] for k in ("gets", "heads", "bytes")}
                        row["object_store"] = wire
                    s.restart_query()
                    diagnostic = s.api("search", {**q, "explain": True})
                    oracle(diagnostic)
                    row.update(plan=diagnostic["index_plan"], coverage=diagnostic["index_coverage"])
                row.update(
                    literal=literal,
                    selectivity=len(expected) / n,
                    options=opts,
                    counters=actual["counters"],
                    sidecar_used=actual["sidecar_used"],
                    physical_io=actual["sidecar_io"],
                )
                total_bytes = sum(len(s.encode()) for s in docs)
                row["logical_corpus_bytes"] = total_bytes
                row["corpus_bytes_per_cpu_s"] = (
                    total_bytes * (1 + p["cases"]) / max(row["server_cpu_s"], 1e-9)
                )
                variants.append(row)
        rebuild = None
        if index:
            # One additional receipt gives compaction two physical fragments.
            s.send(0, batch("rebuild", [event("unrelated", document='{"output":"other"}')]))
            s.project()
            _, rebuild = elapsed(s.project, compact=True)
            oracle(s.api("search", {**q, "explain": True}))
        compact_reads = [r["physical_io"]["gets"] for r in variants if r["sidecar_used"]]
        with tempfile.TemporaryDirectory() as tmp:
            corpus = Path(tmp) / "corpus.json"
            corpus.write_text(
                json.dumps({"documents": docs, "queries": keys, "repeats": p["cases"]})
            )
            args = [BIN / "trajectory-native-search-bench", corpus]
            if not index:
                args.append("--json-kernel")
            native = json.loads(subprocess.check_output(args, text=True))
            if index:
                grams = json.loads(subprocess.check_output([*args, "--ngram"], text=True))
                assert [q["matches"] for q in grams["queries"]] == [q["matches"] for q in native["queries"]]

        return {
            "variants": variants,
            "release_build_ms": build,
            "compacted_release_build_ms": rebuild,
            "indexed_searches_with_one_or_two_ranges_fraction": (
                sum(1 <= n <= 2 for n in compact_reads) / len(compact_reads) if compact_reads else None),
            "rows": n,
            ("native_lance_comparator" if index else "kernel_comparison"): native,
            **({"native_ngram_comparator": grams} if index else {}),
            "reference": "pinned Lance residual scan",
            "source_simd_bytes_per_core_s": 12_000_000_000,
            "source_rejection_fraction": 0.98,
        }


def operators(p):
    variants = []
    for n in p["history_sizes"]:
        with scoped_stack() as s:
            send_rows(s, [event("r%07d" % i) for i in range(n)])
            s.project()
            for physical in [False, True]:
                cuts = {s.scopes[0]: 1}

                def list_oracle(ans):
                    ids = [r["run_id"] for r in ans["rows"]]
                    assert ids == ["r%07d" % i for i in range(8)]
                    return ids

                listing = lambda: s.api(
                    "list", {"size": 8, "cuts": cuts, "physical": physical}
                )
                row = measure(
                    s,
                    listing,
                    list_oracle,
                    p["cases"],
                    "physical" if physical else "reference",
                )
                row.update(rows=n, query="topk", plan=listing()["physical_plan"])
                variants.append(row)
                q = {
                    "scope": s.scopes[0],
                    "release": 1,
                    "entity": "run",
                    "physical": physical,
                    "clauses": [
                        {
                            "scope": "self",
                            "predicates": [{"field": "run_id", "eq": "r0000000"}],
                        }
                    ]
                    * 65,
                }

                def witnesses(ans):
                    matches = ans["entities"]
                    assert len(matches) == 1 and len(matches[0]["witnesses"]) == 65
                    return matches

                request = lambda: s.api("witness", q)
                row = measure(
                    s,
                    request,
                    witnesses,
                    p["cases"],
                    "physical" if physical else "reference",
                )
                ans = request()
                row.update(
                    rows=n,
                    query="scoped_exists",
                    scanned_rows=ans["scanned_rows"],
                    input_bytes=ans["input_bytes"],
                    plan=ans.get("physical_plan"),
                )
                variants.append(row)
    return {"variants": variants}


def neighbors(p):
    variants = []
    for n in p["embedding_sizes"]:
        with (
            tempfile.TemporaryDirectory() as root,
            patch.dict(os.environ, TRAJECTORY_GROUP_INDEX_DIR=root),
            scoped_stack() as s,
        ):
            docs = [
                event(
                    "failed" + str(i),
                    "run.finished",
                    trace="trace" + str(i),
                    status="error",
                    document=json.dumps(
                        {"error": f"connection problem at endpoint {i % 8} shard {i}"}
                    ),
                )
                for i in range(n)
            ]
            send_rows(s, docs)
            s.project()
            expected = None
            for index in ["exact", "hnsw"]:
                req = {
                    "scope": s.scopes[0],
                    "index": index,
                    "neighbors": p["neighbors"],
                }

                def assignments(answer):
                    return sorted(
                        tuple(sorted(r["run_id"] for r in g["runs"]))
                        for g in answer["groups"]
                    )

                def oracle(answer):
                    actual = assignments(answer)
                    assert sorted(i for group in actual for i in group) == sorted(
                        "failed" + str(i) for i in range(n)
                    )
                    return actual

                built = None
                if index == "hnsw":
                    cold_index = s.api("groups", req)
                    built = cold_index["index_build_ms"]
                    assert built is not None and built > 0
                row = measure(
                    s, lambda: s.api("groups", req), oracle, p["cases"], index
                )
                audited = s.api("groups", {**req, "audit_recall": True})
                actual = assignments(audited)
                pairs = lambda parts: {
                    (a, b)
                    for group in parts
                    for i, a in enumerate(group)
                    for b in group[i + 1 :]
                }
                if expected is None:
                    expected = pairs(actual)
                predicted = pairs(actual)
                extra_rate = len(predicted - expected) / max(
                    1, n * (n - 1) // 2 - len(expected)
                )
                missed_rate = len(expected - predicted) / max(1, len(expected))
                assert (
                    extra_rate <= p["extra_pair_rate_max"]
                    and missed_rate <= p["missed_pair_rate_max"]
                ), (n, index, extra_rate, missed_rate)
                row.update(
                    n=n,
                    extra_pair_rate=extra_rate,
                    missed_pair_rate=missed_rate,
                    extra_pairs=len(predicted - expected),
                    missed_pairs=len(expected - predicted),
                    index_bytes=sum(
                        f.stat().st_size for f in Path(root).rglob("*") if f.is_file()
                    ),
                    plan=audited["index_plan"],
                )
                if index == "hnsw":
                    timings = s.api("groups", {**req, "measure_search": True})
                    row.update(build_ms=built, indexed_rows=audited["indexed_rows"],
                               unindexed_rows=audited["unindexed_rows"],
                               generation=audited["index_generation"], assignment_plan=audited["assignment_plan"],
                               neighbor_search=distribution(timings["neighbor_times_ms"]))
                    row["recall_at_k"] = (
                        audited["recall_hits"] / audited["recall_total"]
                    )
                    assert row["recall_at_k"] >= p["recall_floor"]
                variants.append(row)
    from step38 import smoke as held_out

    return {"variants": variants, "held_out_cause_oracle": held_out()}


def telemetry(p):
    from step39 import smoke

    return smoke(repeats=p["tls_pairs"], control=True)


def viewer(p, gpu_profile=None):
    from stage_l import trial

    variants = []
    for backend in ["canvas", "webgl2", "webgpu"]:
        with (
            patch.dict(
                os.environ,
                TRAJECTORY_TEST_RENDERER="" if backend == "canvas" else backend,
                TRAJECTORY_BROWSER_GPU=gpu_profile or os.environ.get("TRAJECTORY_BROWSER_GPU", "headless"),
            ),
            scoped_stack() as s,
        ):
            result = trial(s, p["viewer_spans"])
            row = result["E20"] if "E20" in result else result
            assert row["viewport"] == [1280, 720] and row["pixel_ratio"] == 1, row["viewport"]
            variants.append({"variant": backend, "measurements": row})
    return {"variants": variants}


RUNNERS = {
    "E21": journal,
    "E22": identity,
    "E23": arena,
    "E24": lambda p: search(p, False),
    "E25": lambda p: search(p, True),
    "E26": operators,
    "E27": neighbors,
    "E28": telemetry,
    "E29": viewer,
}

if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--check", choices=CHECKS)
    parser.add_argument("--manifest", action="store_true")
    parser.add_argument(
        "--smoke-driver",
        action="store_true",
        help="minimal correctness run with unscored measurements",
    )
    args = parser.parse_args()
    if args.manifest:
        print(json.dumps({"profile": PROFILE, "checks": CHECKS}, sort_keys=True))
    elif args.check:
        profile = dict(PROFILE)
        if args.smoke_driver:
            profile.update(
                batches=8,
                cases=1,
                identity_segment_sizes=[2],
                identity_cold_pairs=2,
                spans_per_trace=8,
                arena_trace_page_size=3,
                arena_write_rounds=0,
                search_rows=16,
                grants=[65536, 1048576],
                range_gaps=[0, 65536],
                history_sizes=[8, 80],
                embedding_sizes=[8, 16],
                tls_pairs=1,
                viewer_spans=256,
            )
        if args.check == "E29" and not args.smoke_driver:
            result = viewer(profile, gpu_profile="hardware")
        else:
            result = RUNNERS[args.check](profile)
        print(
            json.dumps(
                {
                    "check": args.check,
                    "scored": not args.smoke_driver,
                    "profile": profile,
                    "results": result,
                },
                sort_keys=True,
            )
        )
    else:
        parser.error("select --manifest or --check")
