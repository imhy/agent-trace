"""Compare exact and Lance-filtered event identity lookup on identical public requests."""

import json
import os
import random
import re
import subprocess
import tempfile
import time
from unittest.mock import patch

from scoped_stack import batch, event, scoped_stack
from stage_b import BIN, sql_admin


def project(stack, sealed):
    start = time.perf_counter()
    with tempfile.TemporaryFile() as log:
        with subprocess.Popen([BIN / "trajectory-writer", "--compact" if sealed else "--once"],
                              env=stack.env[0], stdout=log, stderr=log) as proc:
            _, status, usage = os.wait4(proc.pid, 0)
            proc.returncode = os.waitstatus_to_exitcode(status)
        elapsed = time.perf_counter() - start
        log.seek(0)
        lines = log.read().decode().splitlines()
    assert proc.returncode == 0, lines
    cut = next(int(line.removeprefix("Published R")) for line in lines if line.startswith("Published R"))
    filters = [json.loads(line.removeprefix("fact_index ")) for line in lines if line.startswith("fact_index ")]
    return cut, {"elapsed_ms": elapsed*1000, "cpu_s": usage.ru_utime + usage.ru_stime,
                 "peak_kib": usage.ru_maxrss, "sealed": sealed, "filters": filters}


def probe(stack, release, logical_id, present, usage):
    key = "".join(value.encode().hex() + "!" for value in ("acme", "red", "native", "trace", logical_id))
    query = f"SELECT event_id FROM events WHERE identity_key='{key}'"
    stack.restart_query()
    before = usage(stack.query)
    begin = time.perf_counter()
    rows = stack.sql(f"AT RELEASE 'R{release}' EXPLAIN ANALYZE {query}")
    elapsed = time.perf_counter() - begin
    cpu, rss = usage(stack.query)
    plan = next(row["plan"] for row in rows if "ScalarIndexQuery" in row["plan"])
    assert "identity_key_btree" in plan, plan
    metrics = next(line for line in plan.splitlines() if "ScalarIndexQuery" in line)
    def metric(name):
        match = re.search(rf"\b{name}=(\d+)", metrics)
        assert match, metrics
        return int(match[1])
    expected = [{"event_id":logical_id}] if present else []
    assert stack.sql(f"AT RELEASE 'R{release}' {query}") == expected
    return {"present":present, "checked":metric("membership_pages_checked"),
            "skipped":metric("membership_pages_skipped"), "parts_loaded":metric("parts_loaded"),
            "elapsed_s":elapsed, "cpu_s":cpu-before[0], "peak_kib":rss, "plan":plan}


def summary(samples):
    misses = [s for s in samples if not s["present"]]
    checked = sum(s["checked"] for s in misses)
    skipped = sum(s["skipped"] for s in misses)
    elapsed = sum(s["elapsed_s"] for s in samples)
    cold = sum(s["parts_loaded"] for s in samples)
    return {"requests":len(samples), "known_absent":len(misses), "negative_filter_probes":checked,
            "verified_negatives":skipped, "false_positive_pages":checked-skipped,
            "observed_absent_page_fpr":(checked-skipped)/checked if checked else None,
            "cold_exact_page_reads":cold, "cold_exact_pages_per_s":cold/elapsed,
            "query_cpu_s":sum(s["cpu_s"] for s in samples),
            "query_peak_kib":max(s["peak_kib"] for s in samples),
            "sample_plans":{"present":next(s["plan"] for s in samples if s["present"]),
                            "absent":misses[0]["plan"]},
            "samples":[{k:v for k,v in s.items() if k!="plan"} for s in samples]}


def compare(profile, distribution, usage):
    rng = random.Random(profile["seed"])
    n = profile["batches"]
    # Consecutive increments cover the same key range in different fragments.
    keys = list(range(n))
    rng.shuffle(keys)
    rows = [event(f"k{i:06}", trace="trace") for i in range(n)]
    duplicates = [int(n*rng.random()**3) for _ in range(int(n*profile["duplicate_fraction"]/(1-profile["duplicate_fraction"])))]
    results = []
    for cap in profile["identity_segment_sizes"]:
        for mode in ("exact", "tiered"):
            with patch.dict(os.environ, TRAJECTORY_IDENTITY=mode, TRAJECTORY_IDENTITY_TRACE="1"), scoped_stack() as s:
                ledger, builds, ack = {}, [], []
                initial = usage(s.ingests[0])
                def send(req):
                    begin = time.perf_counter()
                    answer = s.send(0, req)
                    ack.append((time.perf_counter()-begin)*1000)
                    assert ledger.setdefault(req["batch_token"], answer) == answer

                for off in range(0, n, cap):
                    for i in keys[off:off+cap]:
                        send(batch(f"new-{i}", [rows[i]]))
                    cut, timing = project(s, False)
                    builds.append(timing)
                    if off == 0:
                        active = cut
                        sealed, timing = project(s, True)
                        builds.append(timing)
                for index, i in enumerate(duplicates):
                    # Half are receipt retries. The other half carry an already
                    # published fact at a new durable receipt position.
                    token = f"repeat-{index}" if index % 2 else f"new-{i}"
                    send(batch(token, [rows[i]]))
                if any(i%2 for i in range(len(duplicates))):
                    cut, timing = project(s, False)
                    builds.append(timing)
                assert sql_admin(s.env[0]["DATABASE_URL"], "SELECT count(*) FROM receipt_batch") == str(len(ledger))
                assert s.sql(f"AT RELEASE 'R{cut}' SELECT count(*) AS n FROM events") == [{"n":n}]
                assert s.sql(f"AT RELEASE 'R{cut}' SELECT count(*) AS n FROM raw_receipts") == [{"n":len(ledger)}]
                actual = s.sql(f"AT RELEASE 'R{cut}' SELECT event_id FROM events ORDER BY event_id")
                assert [r["event_id"] for r in actual] == sorted(row["event_id"] for row in rows)
                ingest_cpu, ingest_rss = usage(s.ingests[0])
                receipt_probes = (s.path/"trajectory-ingest").read_text().count("receipt_exact hit=")
                # Use the interior of the first segment so min/max pruning alone
                # cannot account for every missing key in the small population.
                low, high = min(keys[:cap]), max(keys[:cap])
                count = profile["identity_cold_pairs"]
                samples = {}
                for name, release in (("active", active), ("sealed", sealed), ("mixed", cut)):
                    requests = []
                    for j in range(count):
                        k = low + (j * 199) % max(1, high-low)
                        missing = f"k{k:06}/run.started-missing-{j}"
                        requests.append(probe(s, release, missing, False, usage))
                        present = rows[keys[j % min(cap,n)]]["event_id"]
                        requests.append(probe(s, release, present, True, usage))
                    samples[name] = summary(requests)
                    if mode == "tiered":
                        assert samples[name]["verified_negatives"] > 0, samples[name]
                source_cells = [samples[s]["observed_absent_page_fpr"] for s in ("active","sealed")]
                modeled = sum(source_cells)*100000 if all(x is not None for x in source_cells) else None
                results.append({"variant":mode,"rows_per_publication":cap,"distinct_event_keys":n,
                                "receipt_tokens":len(ledger),"exact_receipt_token_probes":receipt_probes,
                                "ack":distribution(ack),"ingest_cpu_s":ingest_cpu-initial[0],
                                "ingest_peak_kib":ingest_rss,"builds_and_rebuilds":builds,
                                "release_cuts":{"active":active,"sealed":sealed,"mixed":cut},
                                "fact_probes":samples,
                                "extrapolated_cold_false_positive_pages_per_s_one_active_one_sealed":modeled})
    return {"variants":results, "seed":profile["seed"],
            "source":{"events_per_s":100000,"routed_shards":64,"active_filters_per_key":1,
                      "sealed_filters_per_key":1,"cold_probes_per_s_estimate":110},
            "measurement":"cold gateway per EXPLAIN ANALYZE; actual leaf loads, query CPU and process high-water RSS on Linux"}
