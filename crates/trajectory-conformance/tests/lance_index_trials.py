"""Run the three named Lance trials on one build and retain their reference comparisons."""
import argparse
import hashlib
import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile

from stage_b import BIN, ROOT

TESTS = Path(__file__).resolve().parent
TRIALS = {"E22": "step33.py", "E25": "step36.py", "E27": "step38.py"}
BINARIES = ("trajectory", "trajectory-ingest", "trajectory-writer", "trajectory-query", "trajectory-wal-replica")


def record(results, families, pruning=None, scalar_ranges=None):
    """Keep plan evidence attached to the actual trial and distinguish partial coverage."""
    entries = {f"I{n:02}": {"status": "pending"} for n in range(1, 20)}
    entries["I18"] = {"status": "deferred", "scope": "experimental list, spatial and similarity indexes"}
    checks = {
        "I01": ("E22", "exact event B-tree with active Cuckoo and sealed Ribbon filters", "producer receipts and exact revision fold"),
        "I10": ("E25", "TRJSIDX1 decoded leaf positions", "decoded literal at one authorized path"),
        "I11": ("E25", "TRJSIDX1 substring candidates and residual", "decoded substring with the only permitted match in the uncovered tail"),
        "I17": ("E27", "IVF_HNSW_SQ over pinned visible prototypes", "exact neighbors, held-out causes and exact grouping"),
    }
    for key, (trial, mechanism, comparison) in checks.items():
        entries[key] = {"status": "trial passed" if results[trial]["verdict"] == "passed" else "trial failed",
                        "trial": trial, "mechanism": mechanism, "reference": comparison}
    for index, family in (("I09", "Q05"), ("I10", "Q06"), ("I11", "Q07")):
        cases = families.get(family, {}).get("cases", [])
        analyzed = [c for c in cases if c["request"]["explain"] and not c.get("budget_fallback")]
        if index == "I10":
            analyzed = [c for c in analyzed if c["request"]["predicate"].get("test", {}).get("kind") == "text"]
        verified = bool(analyzed) and all(c["execution"] == "lance_index_and_residual"
            and c["index_io"]["segments_used"] > 0 and c["actual_ids"] == c["expected_ids"] for c in analyzed)
        if index == "I09":
            entries[index] = {"status": "trial passed" if verified else "pending", "trial": "Q05",
                              "mechanism": "Lance path dictionary and row-ordinal presence postings",
                              "reference": "literal dotted key, nested component, null, empty object and pinned complement"}
        entries[index]["public_cases"] = {"family": family, "cases": len(cases), "analyzed": len(analyzed),
                                         "indexed_and_exact_agree": verified}
    typed_cases = [c for c in families.get("Q06", {}).get("cases", []) if c["request"]["explain"]
                   and c["request"]["predicate"].get("test", {}).get("kind") in
                   {"range", "number_equals", "boolean_equals", "string_equals", "is_null"}]
    indexed = [c for c in typed_cases if c.get("index_io", {}).get("typed_segments", 0) > 0]
    kinds = {c["request"]["predicate"]["test"]["kind"] for c in indexed}
    fallback = [c for c in typed_cases if c.get("budget_fallback")]
    verified = (kinds == {"range", "number_equals", "boolean_equals", "string_equals", "is_null"}
                and {c["request"]["release"] for c in indexed} >= {1, 2, 4} and bool(fallback)
                and any(c["index_io"]["scalar_postings"] > 0 for c in indexed)
                and all(c["actual_ids"] == c["expected_ids"] for c in typed_cases))
    entries["I08"] = {"status": "trial passed" if verified else "pending", "trial": "Q06",
                      "mechanism": "Lance TRJSIDX1 typed path postings and ordered decimal intervals",
                      "typed_index_cases": len(indexed), "byte_budget_fallback_cases": len(fallback),
                      "reference": "strict JSON decoder at the same pinned cut and grant"}
    feedback = families.get("Q10", {}).get("feedback_index", {}).get("cases", [])
    physical = {c["physical_index"] for c in feedback if c.get("physical_index")
                and c["physical_index"] in c["physical_plan"] and "ScalarIndexQuery" in c["physical_plan"]}
    fields = {"subject_key", "feedback_id", "feedback_key", "score", "revision", "value_bool",
              "value_number", "value_text"}
    verified = (physical == {field + "_btree" for field in fields}
                and {c["execution"] for c in feedback} == {"feedback_current", "feedback_history_winners"}
                and any("subject" in c["request"] and "score_gte" in c["request"] and not c["actual"]
                        for c in feedback)
                and all(c["actual"] == c["expected"] for c in feedback))
    entries["I13"] = {"status": "trial passed" if verified else "pending", "trial": "Q10",
                      "mechanism": "Lance B-trees on winning feedback instances and typed scalar columns",
                      "reference": "raw revision and receipt-order fold at the same cut and grant",
                      "public_cases": len(feedback), "physical_indexes": sorted(physical)}
    q10 = families.get("Q10", {})
    experiments = q10.get("experiments", q10)
    monitor = families.get("Q15", {})
    comparisons = experiments.get("comparisons", [])
    membership_plans = experiments.get("membership_plans", {})
    indexed = {field for field, plan in membership_plans.items() if any(
        "ScalarIndexQuery" in line["plan"] and field + "_btree" in line["plan"] for line in plan)}
    restored = monitor.get("restored_catalog", {})
    pin = restored.get("pin", {})
    if (indexed == {"subject_key", "dataset_id", "experiment_id", "example_id"}
            and {c["release"] for c in comparisons} >= {1, 2, 3, 4, 5, 6}
            and {c["operation"] for c in comparisons} == {"compare-experiments", "export-experiments"}
            and {c["membership"] for c in comparisons} == {"experiment_membership", "experiment_membership_history"}
            and all(c["actual"] == c["expected"] for c in comparisons)
            and pin.get("execution") == monitor.get("execution") and pin.get("pin") and pin.get("cut")
            and len(pin.get("actions", [])) == 2 and restored.get("redelivery") == monitor.get("delivery")
            and restored.get("export_digest") == monitor["pinned_export"]["sha256"]
            and monitor["recovery"]["transition"] == "recovery" and monitor["revoked"]["matched"] == 0):
        entries["I16"] = {"status": "partial", "tier": "sealed", "trials": ["Q10", "Q15"],
                          "mechanism": "Lance winning experiment membership and pinned monitor output",
                          "membership_fields": sorted(indexed), "comparison_cases": len(comparisons),
                          "restored_frontier": pin["cut"], "restored_outbox_actions": len(pin["actions"]),
                          "reference": "pinned observation history, ledger membership and restored catalog",
                          "remaining": "qualify reverse export membership and correction-repair dependencies"}
    exports = monitor.get("reverse_exports", {})
    export_cases = exports.get("cases", [])
    repair = monitor.get("stream_repair", {})
    repair_cases = repair.get("cases", [])
    pairs = {(case["table"], case["release"]) for case in repair_cases}
    directions = repair.get("plans", {})
    if (entries["I16"]["status"] == "partial"
            and {case["release"] for case in export_cases} >= {1,2,3}
            and all(case["expected"] == case["actual"] for case in export_cases)
            and all("subject_key_btree" in exports.get(plan, "") and "ScalarIndexQuery" in exports[plan]
                    for plan in ("plan","rebuilt_plan"))
            and pairs == {(table,cut) for table in ("runs","trace_edges") for cut in (1,2,3,4,5)}
            and {case["window"] for case in repair_cases} == {1767225600,1767225900}
            and all(case["expected"] == case["actual"] for case in repair_cases)
            and all(any("ScalarIndexQuery" in row["plan"] and (direction == "forward" or "stream_window_epoch_s_btree" in row["plan"])
                        for row in directions.get(table+"/"+direction, []))
                    for table in ("runs","trace_edges") for direction in ("forward","reverse"))
            and repair.get("restored_release") == 2 and repair.get("compacted_release") == 5):
        entry = entries["I16"]
        entry.pop("remaining")
        entry.update(status="trial passed", reverse_export_cases=len(export_cases), stream_membership_cases=len(repair_cases),
                     mechanism="Lance experiment winners, reverse export directory and indexed stream window contributions",
                     reference="independent memberships and signed repairs, original execution pins and restored outbox")
    tree = families.get("Q02", {})
    directory = tree.get("directory", [])
    if (directory and {cut["release"] for cut in directory} == {tree["old_release"], tree["after_compaction"]}
            and all(cut["actual_keys"] and cut["actual_keys"] == cut["expected_keys"]
                    and all(any(index in line["plan"] and "ScalarIndexQuery" in line["plan"] for line in cut[plan])
                            for plan, index in (("point_plan", "run_id_btree"), ("membership_plan", "trace_id_btree")))
                    for cut in directory)):
        entries["I02"] = {"status": "partial", "trial": "Q02", "releases": [cut["release"] for cut in directory],
                          "mechanism": "Lance B-trees on run and trace identity with exact scoped residuals",
                          "reference": "colliding external IDs and denied scope at the old cut and after compaction",
                          "remaining": "measure cold and warm planning at tenfold history on the same candidate"}
    adjacency = families.get("Q02", {}).get("adjacency", {}).get("cases", [])
    edges = {(case["request"]["kind"], case["request"]["direction"]) for case in adjacency
             if case["expected"] == case["actual"] and "ScalarIndexQuery" in case["plan"]}
    typed_edges = {(kind, direction) for kind in ("parent", "attempt_of", "retry_of")
                   for direction in ("outgoing", "incoming")}
    if edges == typed_edges:
        entries["I04"] = {"status": "partial", "trial": "Q02", "public_cases": len(adjacency),
                          "mechanism": "Lance B-trees on forward and reverse typed endpoints",
                          "reference": "independent parent, attempt and retry ledger before and after relinking",
                          "remaining": "qualify thread membership and separately scoped cross-trace links"}
        threads = families.get("Q08", {})
        reverse = threads.get("reverse_memberships", [])
        plans = threads.get("membership_plans", {})
        if (reverse and all(row["actual"] == row["expected"] for row in reverse)
                and {row["release"] for row in reverse} >= {1, 3, 4}
                and all(any("ScalarIndexQuery" in line["plan"] and index in line["plan"]
                            for line in plans.get(direction, []))
                        for direction, index in (("thread_to_turns", "thread_id_btree"), ("run_to_thread", "run_id_btree")))):
            entries["I04"].update(thread_trial="Q08", reverse_membership_cases=len(reverse),
                                  remaining="qualify separately scoped cross-trace links")
    links = tree.get("links", {}).get("cases", [])
    witnesses = families.get("Q04", {}).get("cases", [])
    directions = {case["request"]["direction"] for case in links if case["actual"]
                  and "ScalarIndexQuery" in case["plan"] and
                  ("to_key_btree" if case["request"]["direction"] == "incoming" else "from_key_btree") in case["plan"]}
    if (entries["I04"].get("thread_trial") and directions == {"outgoing","incoming"}
            and tree.get("actual_pinned_pages") == tree.get("expected_pinned_pages") == [["p"], ["c"]]
            and {case["request"]["kind"] for case in links} == {"link","spawn","join","send_receive","continuation","corrects"}
            and {state for case in links for _, _, state in case["actual"]} == {"resolved","unresolved"}
            and {case["principal"] for case in links} >= {"fixture-reader","red-only"}
            and {case["request"]["release"] for case in witnesses} >= {1,2,3}
            and all(case["actual"] == case["expected"] for case in links + witnesses)):
        del entries["I04"]["remaining"]
        entries["I04"].update(status="trial passed", tier="sealed", cross_trace_cases=len(links),
                              witness_cases=len(witnesses), trials=["Q02","Q04","Q08"],
                              reference="scoped endpoint ledger, independent witness sets and pinned thread membership")
    if pruning and pruning.get("index") == "I05":
        layouts = [pruning[order] for order in ("sorted", "shuffled")]
        def valid_layout(layout):
            return (layout["fragments_removed"] > 0
                    and len(layout["missing_bounds"]["uncovered"]) == 1
                    and layout["pinned_tail_after_rewrite"]["uncovered"] == layout["missing_bounds"]["uncovered"]
                    and layout["rebuilt"]["uncovered"] == []
                    and all(len(q["paths"]) == 2 and all(arm["ids"] == q["expected"] for arm in q["paths"])
                            for cut in ("historical", "missing_bounds", "pinned_tail_after_rewrite", "rebuilt")
                            for q in layout[cut]["queries"]))
        entries["I05"] = {"status": "trial passed" if all(map(valid_layout, layouts)) else "pending",
                          "tier": "sealed", "trial": "pruning_trial",
                          "mechanism": "Lance zone-map range and null filtering plus uncovered-row evaluation",
                          "reference": "exhaustive ordered scan and independent rank-20 ledger across rewrite"}
    if scalar_ranges and scalar_ranges.get("index") == "I07":
        cases = {"id_equal", "id_in", "utc_nanosecond", "latency_nanosecond", "price_cents", "negative_cent", "numeric_null"}
        cuts = [scalar_ranges[key] for key in ("original", "uncovered", "pinned_after_rewrite", "rebuilt")]
        verified = all({q["name"] for q in cut["cases"]} == cases
                       and {f["name"] for f in cut["fields"]} == {"external_id", "at", "latency_ns", "price"}
                       and all({arm["indexed"] for arm in q["paths"]} == {False, True}
                               and all(arm["ids"] == q["expected"] for arm in q["paths"])
                               for q in cut["cases"])
                       and all(len(f["uncovered"]) == (i in (1, 2)) for f in cut["fields"])
                       for i, cut in enumerate(cuts))
        entries["I07"] = {"status": "trial passed" if verified else "pending",
                          "tier": "sealed", "trial": "scalar_range_trial",
                          "mechanism": "typed Lance B-trees on IDs, timestamps, durations and scaled decimals",
                          "reference": "exhaustive scans and row ledger across promotion correction, missing coverage and rebuild"}
    lookup = families.get("Q01", {})
    bound = lookup.get("payload_bindings", {})
    if bound:
        fields = {p["field"] for p in bound["plans"] if
                  any(p["field"] + "_btree" in row["plan"] and "ScalarIndexQuery" in row["plan"] for row in p["plan"])}
        verified = (lookup.get("actual_ids") == lookup.get("expected_ids") == ["a","b"]
                    and lookup.get("metadata_body_bytes") == lookup.get("metadata_body_gets") == 0
                    and lookup.get("erased_attachment") == lookup.get("revoked_attachment") == "denied"
                    and fields == {"run_key","domain_id","payload_ref"}
                    and bound["rebuilt_bindings"] > 0 and bound["restored_ciphertext_packs"] > 0
                    and bound["denied_body_bytes"] == 0 and bound["retained_body_bytes"] > 0
                    and {case["release"] for case in bound["cases"]} >= {1,3,4}
                    and all(case["actual"] == case["expected"] for case in bound["cases"]))
        entries["I15"] = {"status": "trial passed" if verified else "pending", "tier":"sealed", "trial":"Q01",
                          "mechanism":"Lance run, reference and domain B-trees plus current key custody",
                          "reference":"independent attachment bindings, held and erased domains, restored encrypted packs",
                          "dependency_cases":len(bound["cases"]), "physical_fields":sorted(fields),
                          "external_sharing":"disabled"}
    ordered = families.get("Q03", {})
    remap = ordered.get("row_remap", {})
    if remap:
        before, corrected, compacted = remap["addresses"]
        snapshots = remap["snapshots"]
        points = remap["points"]
        verified = (before["a"] != corrected["a"] and before["b"] == corrected["b"] != compacted["b"]
                    and any(f["deletion_file"] for f in snapshots[1]["fragments"])
                    and {(p["release"],p["trace"]) for p in points} == {(r,t) for r in (1,2,3) for t in ("a","b")}
                    and all(p["actual"] == p["expected"] for p in points)
                    and ordered["actual_page_one"] == ordered["sql_page_one"] == ordered["expected_page_one"]
                    and ordered["actual_continuation"] == ordered["expected_continuation"]
                    and ordered["actual_continuation"] == [["b","tie"]]
                    and ordered["fresh_compacted_page"][-1] == ["b","tie"])
        entries["I19"] = {"status":"trial passed" if verified else "pending", "tier":"sealed",
                          "trials":["Q01","Q03"], "reference":"producer identities and pinned ordinal-20 cursor",
                          "mechanism":"Lance deletion files, physical row-address remap and versioned indexes",
                          "point_reads":len(points), "memwal":"disabled by Stage D"}
    usage = families.get("Q12", {}).get("bucket_trial", {})
    if usage:
        cases = usage["cases"]
        fields = {field for field, plan in usage["plans"].items()
                  if any(field + "_btree" in row["plan"] and "ScalarIndexQuery" in row["plan"] for row in plan)}
        if (fields == {"user_id", "window_epoch_s"}
                and {case["population"]["input"] for case in cases} == {"completed_root_usage_5m", "run_contributions"}
                and {case["request"]["release"] for case in cases} >= {1, 3, 4}
                and all(case["actual"] == case["expected"] and case["population"]["grain"] == "completed_root"
                        and case["population"]["policy"] for case in cases)):
            entries["I14"] = {"status": "partial", "trial": "Q12", "tier": "sealed",
                              "mechanism": "versioned completed-root usage buckets and exact run contributions",
                              "reference": "independent corrected root membership, usage and exact quantiles",
                              "bucket_cases": len(cases), "physical_fields": sorted(fields),
                              "remaining": "qualify trace and thread summaries at their declared grain"}
    traces = families.get("Q09", {}).get("trace_trial", {})
    turns = families.get("Q08", {}).get("turn_trial", {})
    if entries["I14"]["status"] == "partial" and traces and turns:
        def whole_groups(report, table, index):
            cases = report["cases"]
            return (any(index in row["plan"] and "ScalarIndexQuery" in row["plan"] for row in report["plan"])
                    and {case["input"] for case in cases} == {table, "run_contributions"}
                    and len({case["request"]["release"] for case in cases}) >= 3
                    and all(case["actual"] == case["expected"] for case in cases))
        if (whole_groups(traces, "trace_summaries", "status_btree")
                and whole_groups(turns, "thread_turn_summaries", "thread_id_btree")
                and turns["turn_statistics"]["p95_ns"] == 1_800_000_000_000):
            entry = entries["I14"]
            entry.pop("remaining")
            entry.update(status="trial passed", trials=["Q08", "Q09", "Q12"],
                         trace_cases=len(traces["cases"]), turn_cases=len(turns["cases"]),
                         mechanism="versioned Lance trace, turn and completed-root summaries with exact run contributions",
                         reference="independent grouped population, visibility, currency and nearest-rank quantiles at pinned cuts")
    if (entries["I19"]["status"] == "trial passed" and ordered.get("fragment_bound_expected")
            and ordered["fragment_bound_expected"] == ordered.get("fragment_bound_actual")):
        entries["I03"] = {"status": "partial", "trial": "Q03", "tier": "sealed",
                          "mechanism": "Lance ordered status and start-key ranges with scoped tie-breaks",
                          "reference": "exhaustive rank-20 page and pinned continuation after correction and compaction",
                          "verified_orders": ["newest runs"],
                          "remaining": "qualify root and oldest listings and the tenfold-history first-page workload"}
    orders = ordered.get("run_orders", {})
    cases = orders.get("orders", [])
    columns = {"newest":"start_order_key", "oldest":"oldest_order_key",
               "newest_roots":"root_newest_key", "oldest_roots":"root_oldest_key"}
    combinations = {(order,release,window) for order in columns
                    for release,window in ((1,False),(1,True),(2,False),(3,False))}
    if (entries["I03"].get("trial") == "Q03" and orders.get("pinned_cursors") == orders.get("revoked_cursors") == 4
            and {(c["order"], c["red_release"], c["window"]) for c in cases} == combinations
            and all(c["expected"] == c["actual"] for c in cases)
            and all(any("ScalarIndexQuery" in row["plan"] and column + "_btree" in row["plan"]
                        for row in orders.get("plans", {}).get(order, [])) for order,column in columns.items())):
        entries["I03"].update(verified_orders=["newest runs","oldest runs","newest roots","oldest roots"],
                              order_cases=len(cases), remaining="repeat the tenfold-history budget on the same candidate")
    for index, mechanism, fallback in (
        ("I06", "optional bitmap and label-list", "scalar status predicates and exact decoded facet membership"),
        ("I12", "optional Bloom-filter skipping", "exact B-tree and residual scan"),
    ):
        entries[index] = {"status": "disabled", "mechanism": mechanism, "reference": fallback}
    return entries


def scored_record(smoke, point, ordered):
    """Combine exact smoke and history measurements from the same frozen artifacts."""
    matrix = {f"I{n:02}": dict(smoke.get(f"I{n:02}", {"status": "missing"})) for n in range(1, 20)}
    if point:
        entry = matrix["I02"]
        entry["history"] = point
        if entry.get("trial") == "Q02" and point["traces"] == 21 and point["history_multiplier"] >= 10:
            if point["within_planning_budget"]:
                entry["status"] = "trial passed"
                entry.pop("remaining", None)
            else:
                entry["status"] = "budget missed"
    if ordered:
        entry = matrix["I03"]
        entry["history"] = ordered
        if entry.get("trial") == "Q03" and ordered["history_multiplier"] >= 10:
            if not ordered["within_read_budget"]:
                entry["status"] = "budget missed"
            elif set(entry.get("verified_orders", [])) >= {"newest runs", "oldest runs", "newest roots", "oldest roots"}:
                entry["status"] = "trial passed"
                entry.pop("remaining", None)
            else:
                entry["remaining"] = "qualify the remaining public run and root orders"
    permitted = {"I06": "disabled", "I12": "disabled", "I18": "deferred"}
    gates = [f"{index} {entry['status']}" for index, entry in matrix.items()
             if entry["status"] != "trial passed" and entry["status"] != permitted.get(index)]
    return matrix, gates


def sha(path):
    with path.open("rb") as f:
        return hashlib.file_digest(f, "sha256").hexdigest()


def candidate(configuration):
    cargo = ["cargo", *configuration, "metadata", "--format-version", "1", "--locked", "--offline"]
    metadata = json.loads(subprocess.check_output(cargo, cwd=ROOT))
    writer = next(p for p in metadata["packages"] if p["name"] == "trajectory-writer")
    node = next(n for n in metadata["resolve"]["nodes"] if n["id"] == writer["id"])
    lance_id = next(d["pkg"] for d in node["deps"] if d["name"] == "lance")
    lance = next(p for p in metadata["packages"] if p["id"] == lance_id)
    source = {"version": lance["version"], "source": lance["source"]}
    if lance["source"] is None:
        folder = Path(lance["manifest_path"]).parent
        source["commit"] = subprocess.check_output(["git", "rev-parse", "HEAD"], cwd=folder, text=True).strip()
        source["dirty"] = bool(subprocess.check_output(["git", "status", "--porcelain"], cwd=folder))
    return {"agent_trace": subprocess.check_output(["git", "rev-parse", "HEAD"], cwd=ROOT, text=True).strip(),
            "lance": source, "lock_sha256": sha(ROOT / "Cargo.lock"),
            "sha256": {name: sha(BIN / name) for name in BINARIES},
            "fixtures_sha256": {name: sha(TESTS / name) for name in (*TRIALS.values(), "query_documents.py", "query_feedback.py", "query_adjacency.py", "query_threads.py", "query_tree.py", "query_links.py", "stage_h.py", "stage_f.py", "query_lookup.py", "query_payload_bindings.py", "query_activity.py", "query_stats.py", "query_experiments.py", "query_monitor.py", "query_run_orders.py", "query_stream_dependencies.py", "scoped_stack.py")}}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--cargo-config", help="Cargo source override for a local engine trial")
    args = parser.parse_args()
    config = ["--config", args.cargo_config] if args.cargo_config else []
    subprocess.run(["cargo", *config, "build", "--workspace", "--bins", "--locked"], cwd=ROOT, check=True)
    subprocess.run(["cargo", *config, "build", "--locked", "-p", "trajectory-writer",
                    "--example", "row_mapping_trial"], cwd=ROOT, check=True)
    before = candidate(config)
    results = {}
    for check, script in TRIALS.items():
        run = subprocess.run([sys.executable, TESTS / script], cwd=ROOT, stdout=subprocess.PIPE, text=True)
        if run.returncode:
            results[check] = {"verdict": "failed", "exit_code": run.returncode}
            continue
        trial = json.loads(run.stdout)
        if trial["check"] != check:
            raise ValueError(f"unexpected trial {trial['check']} for {script}")
        results[check] = {"verdict": "passed", "result": trial}
    run = subprocess.run([sys.executable, TESTS / "query_documents.py"], cwd=ROOT, stdout=subprocess.PIPE,
                         text=True, env={**os.environ, "TRAJECTORY_REQUIRE_DOCUMENT_INDEX": "1"})
    families = {} if run.returncode else json.loads(run.stdout)
    feedback = subprocess.run([sys.executable, TESTS / "query_feedback.py"], cwd=ROOT,
                              stdout=subprocess.PIPE, text=True)
    if feedback.returncode == 0:
        families["Q10"] = {"feedback_index": json.loads(feedback.stdout)}
    experiments = subprocess.run([sys.executable, TESTS / "query_experiments.py"], cwd=ROOT, stdout=subprocess.PIPE, text=True)
    if experiments.returncode == 0:
        families.setdefault("Q10", {})["experiments"] = json.loads(experiments.stdout)
    monitor = subprocess.run([sys.executable, TESTS / "query_monitor.py"], cwd=ROOT, stdout=subprocess.PIPE, text=True)
    if monitor.returncode == 0:
        families["Q15"] = json.loads(monitor.stdout)
    repair = subprocess.run([sys.executable, TESTS / "query_stream_dependencies.py"], cwd=ROOT, stdout=subprocess.PIPE, text=True)
    if repair.returncode == 0:
        families.setdefault("Q15", {})["stream_repair"] = json.loads(repair.stdout)
    tree = subprocess.run([sys.executable, TESTS / "query_tree.py"], cwd=ROOT, stdout=subprocess.PIPE, text=True)
    if tree.returncode == 0:
        families["Q02"] = json.loads(tree.stdout)
    adjacency = subprocess.run([sys.executable, TESTS / "query_adjacency.py"], cwd=ROOT,
                               stdout=subprocess.PIPE, text=True)
    if adjacency.returncode == 0:
        families.setdefault("Q02", {})["adjacency"] = json.loads(adjacency.stdout)
    links = subprocess.run([sys.executable, TESTS / "query_links.py"], cwd=ROOT, stdout=subprocess.PIPE, text=True)
    if links.returncode == 0:
        families.setdefault("Q02", {})["links"] = json.loads(links.stdout)
    witnesses = subprocess.run([sys.executable, TESTS / "stage_h.py"], cwd=ROOT, stdout=subprocess.PIPE, text=True,
                               env={**os.environ,"WITNESS_SCALE":"1"})
    if witnesses.returncode == 0:
        families["Q04"] = json.loads(witnesses.stdout)["Q04"]
    threads = subprocess.run([sys.executable, TESTS / "query_threads.py"], cwd=ROOT,
                             stdout=subprocess.PIPE, text=True)
    if threads.returncode == 0:
        families["Q08"] = json.loads(threads.stdout)
    with tempfile.TemporaryDirectory() as out:
        report = Path(out) / "ordered.json"
        ordered = subprocess.run([sys.executable, TESTS / "stage_f.py", "--verify-row-remap", "--query-report", report],
                                 cwd=ROOT, stdout=sys.stderr)
        if ordered.returncode == 0:
            families["Q03"] = json.loads(report.read_bytes())
    lookup = subprocess.run([sys.executable, TESTS / "query_lookup.py"], cwd=ROOT, stdout=subprocess.PIPE, text=True)
    if lookup.returncode == 0:
        families["Q01"] = json.loads(lookup.stdout)
    bindings = subprocess.run([sys.executable, TESTS / "query_payload_bindings.py"], cwd=ROOT, stdout=subprocess.PIPE, text=True)
    if bindings.returncode == 0:
        families.setdefault("Q01", {})["payload_bindings"] = json.loads(bindings.stdout)
    activity = subprocess.run([sys.executable, TESTS / "query_activity.py"], cwd=ROOT, stdout=subprocess.PIPE, text=True)
    if activity.returncode == 0:
        families["Q12"] = json.loads(activity.stdout)
    stats = subprocess.run([sys.executable, TESTS / "query_stats.py"], cwd=ROOT, stdout=subprocess.PIPE, text=True)
    if stats.returncode == 0:
        families["Q09"] = json.loads(stats.stdout)
    engine = {}
    for key, example in (("fragment_pruning", "pruning_trial"), ("scalar_ranges", "scalar_range_trial")):
        trial = subprocess.run(["cargo", *config, "run", "--quiet", "--locked", "-p", "trajectory-writer",
                                "--example", example], cwd=ROOT, stdout=subprocess.PIPE, text=True)
        engine[key] = None if trial.returncode else json.loads(trial.stdout)
    requirements = record(results, families, engine["fragment_pruning"], engine["scalar_ranges"])
    if before != candidate(config):
        raise RuntimeError("candidate changed during index qualification")
    print(json.dumps({"candidate": before, "trials": results, "query_families": families, **engine, "index_requirements": requirements}, sort_keys=True))
    return int(bool(experiments.returncode or monitor.returncode or repair.returncode or run.returncode or feedback.returncode or tree.returncode or adjacency.returncode or links.returncode or lookup.returncode or bindings.returncode or ordered.returncode or witnesses.returncode or threads.returncode or activity.returncode or stats.returncode or not all(engine.values()))
               or any(v["verdict"] != "passed" for v in results.values())
               or any(requirements[index]["status"] != "trial passed" for index in
                      ("I01", "I04", "I05", "I07", "I08", "I09", "I10", "I11", "I13", "I14", "I15", "I16", "I17", "I19")))


if __name__ == "__main__":
    sys.exit(main())
