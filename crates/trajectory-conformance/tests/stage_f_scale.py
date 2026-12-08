"""Compare identical pinned trace lookups at two history sizes using the Stage E store."""

import argparse
import hashlib
import json
import random
import time
from contextlib import ExitStack
from datetime import timedelta
from pathlib import Path

from stage_b import ROOT, sql_admin
from stage_e import BASE, BATCH, Services, cli, local_env, write_json
from stage_e_meter import query_meter
from stage_e_report import distribution
from stage_f_live import MEDIAN_TARGET_MS, full_tree, verify
from stage_f_point import cold_points


def sample_traces(ledger, cut, seed):
    eligible = []
    with ledger.open("rb") as stream:
        for line in stream:
            if b'"kind": "receipt"' not in line:
                continue
            ack = json.loads(line)
            r = ack["receipt"]
            if r["batch_seq"] < cut[r["partition"]]:
                eligible.append(int(ack["token"].removeprefix("load-")))
    rng = random.Random(seed)
    # Use distinct early batches, with the same sampled traces at both releases.
    selected = {
        b: rng.randrange(BATCH // 4) for b in rng.sample(sorted(eligible), min(20, len(eligible)))
    }
    assert selected
    traces = [("tr7", "p7", "ok", ["p7", "a1", "a2"])]
    with ledger.open("rb") as stream:
        for line in stream:
            if b'"kind": "send"' not in line:
                continue
            item = json.loads(line)
            b = int(item["token"].removeprefix("load-"))
            if b in selected:
                i = selected[b] * 4
                events = json.loads(item["body"])["events"][i : i + 4]
                trace, run = events[0]["trace_id"], events[0]["run_id"]
                traces.append((trace, run, events[-1]["status"], [run, events[1]["attempt_id"]]))
                if len(traces) == len(selected) + 1:
                    break
    return traces


def measure_trace(active, release, saved, expected, counter=None):
    trace, run, status, ids = expected

    def timed(name, query):
        before = counter() if counter else {}
        start = time.perf_counter_ns()
        result = query()
        elapsed = (time.perf_counter_ns() - start) / 1e6
        after = counter() if counter else {}
        sample = saved.setdefault(name, {}).setdefault(trace, {})
        sample.update({k: after[k] - before[k] for k in before} if counter else {"ms": elapsed})
        assert not sample.get("errors")
        return result

    page = timed(
        "first_page",
        lambda: cli(active, "trace", trace, "--release", release, "--page-size", "2"),
    )
    nodes = timed("full_tree", lambda: full_tree(active, trace, release))
    keyed = timed("single_run", lambda: cli(active, "run", trace, run, "--release", release))
    assert page["release"] == keyed["release"] == release
    assert [n["id"] for n in nodes] == ids
    assert nodes[:2] == page["nodes"] and nodes[0] == keyed["node"]
    assert nodes[0]["status"] == status


def measure(output, env, history, base_cut, seconds, seed, report_path):
    def events(row):
        return BATCH * sum(a - b for a, b in zip(row["next_batch_exclusive"], base_cut))

    large = history[-1]
    small = next((r for r in reversed(history) if 0 < events(r) <= events(large) // 10), None)
    if small is None:
        raise ValueError(
            "Need two published load cuts spanning 10× history. Use the default 30-minute fixture."
        )
    traces = sample_traces(output / "producer.jsonl", small["next_batch_exclusive"], seed)
    releases = {"small": f"R{small['release']}", "large": f"R{large['release']}"}
    raw = {label: {} for label in releases}

    with ExitStack() as stack:
        Services(env, output, stack).start("query")
        for label, release in releases.items():
            for trace in traces:
                measure_trace(env, release, raw[label], trace)
            end = BASE + timedelta(seconds=seconds)
            params = ["--release", release, "--start", BASE.isoformat(), "--end", end.isoformat()]
            fast = cli(env, "failed", *params)
            sql = f"""AT RELEASE '{release}' SELECT run_id,start_time FROM runs WHERE project_id='trajectory'
                AND status='error' AND start_time>=TIMESTAMP '{BASE.isoformat()}'
                AND start_time<TIMESTAMP '{end.isoformat()}' ORDER BY start_time DESC,run_id ASC LIMIT 20"""
            assert fast == cli(env, "sql", sql)
    with ExitStack() as stack:
        proxy, counter = stack.enter_context(query_meter(env["AWS_ENDPOINT_URL"]))
        Services(env, output, stack).start("query", AWS_ENDPOINT_URL=proxy)
        for label, release in releases.items():
            for trace in traces:
                measure_trace(env, release, raw[label], trace, counter)

    summary = {}
    for label, cells in raw.items():
        summary[label] = {
            name: {
                metric: distribution([s[metric] for s in values.values()])
                for metric in ("ms", "bytes", "gets", "heads")
            }
            for name, values in cells.items()
        }
    ratios = {
        name: distribution(
            [large_samples[k]["bytes"] / raw["small"][name][k]["bytes"] for k in large_samples]
        )
        for name, large_samples in raw["large"].items()
    }
    result = {
        "seed": seed,
        "releases": releases,
        "load_events": {"small": events(small), "large": events(large)},
        "trace_count": len(traces),
        "trace_ids": [t[0] for t in traces],
        "summary": summary,
        "matched_page_byte_ratios": ratios,
        "history_multiplier": events(large) / events(small),
        "trace_page_p95_ratio_within_2x": ratios["first_page"]["p95"] <= 2,
    }
    result["point_lookup"] = cold_points(output, env, releases, traces)
    write_json(report_path.with_name(report_path.stem + "-samples.json"), raw)
    write_json(report_path, result)
    print(
        f"{len(traces)} identical traces, {result['history_multiplier']:.2f}x history, paired P95 byte ratio {ratios['first_page']['p95']:.3f}.",
        flush=True,
    )
    return result


if __name__ == "__main__":
    if not __debug__:
        raise SystemExit("Stage F requires Python assertions for qualification")
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--output", type=Path, required=True, help="completed Stage E workload directory"
    )
    args = parser.parse_args()
    env = local_env()
    env.setdefault("AWS_ENDPOINT_URL", "http://127.0.0.1:9000")
    load = json.loads((args.output / "load.json").read_bytes())
    history = json.loads((args.output / "release-timeline.json").read_bytes())
    demo = int(load["demo"]["after_late_event"][1:])
    base = next(row["next_batch_exclusive"] for row in history if row["release"] == demo)
    report = args.output / "stage-f-scale.json"
    result = measure(args.output, env, history, base, load["seconds"], load["seed"], report)

    result["concurrent_queries"] = verify(args.output, load, history)
    result["concurrent_median_targets"] = {
        query: {
            "target_ms": target,
            "p50_ms": result["concurrent_queries"][query]["p50"],
            "within_target": result["concurrent_queries"][query]["p50"] <= target,
        }
        for query, target in MEDIAN_TARGET_MS.items()
    }
    measured = json.loads((args.output / "results.json").read_bytes())
    result["ack_to_visible_p95_ms"] = measured["publication"]["ack_to_sealed_ms"]["p95"]
    result["f1_pass"] = result["ack_to_visible_p95_ms"] <= 5000
    result["all_events_verified"] = (
        measured["verified_events"] == load["seconds"] * load["events_per_second"]
    )
    directory = sql_admin(
        env["DATABASE_URL"],
        """SELECT count(*),coalesce(sum(byte_length),0),
        pg_total_relation_size('release_index_page') FROM release_index_page""",
    )
    pages, object_bytes, catalog_bytes = map(int, directory.split("|"))
    assert pages == object_bytes == 0, "candidate wrote application-owned index pages"
    result["directory"] = {
        "pages": pages,
        "packed_object_bytes": object_bytes,
        "catalog_bytes_including_indexes": catalog_bytes,
    }
    # The Stage E report includes exact binary hashes. Record workspace sources
    # as well so a benchmark from an uncommitted checkout can be identified.
    paths = [
        ROOT / "Cargo.lock",
        ROOT / "Cargo.toml",
        *ROOT.glob("crates/*/Cargo.toml"),
        *ROOT.glob("crates/*/src/**/*.rs"),
        *ROOT.glob("crates/*/sql/*.sql"),
    ]
    sources = {
        str(p.relative_to(ROOT)): hashlib.sha256(p.read_bytes()).hexdigest() for p in sorted(paths)
    }
    write_json(args.output / "stage-f-source.json", sources)
    result["evidence_sha256"] = {
        name: hashlib.sha256((args.output / name).read_bytes()).hexdigest()
        for name in (
            "results.json",
            "live-queries.json",
            "stage-f-scale-samples.json",
            "stage-f-source.json",
        )
    }
    write_json(report, result)
    assert result["all_events_verified"] and result["f1_pass"], (
        "Stage F freshness or ledger target missed"
    )
    assert result["trace_page_p95_ratio_within_2x"], "object bytes grew with unrelated history"
