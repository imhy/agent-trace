"""Cold and warm scoped point reads at the same two history cuts as E14."""
from contextlib import ExitStack
import json
from urllib.parse import parse_qs, urlsplit

from stage_e import Services, cli
from stage_e_meter import query_meter
from stage_e_report import distribution


def planning_budget(summary):
    return all(summary[phase][metric]["within_2x"] for phase in ("cold", "warm")
               for metric in ("planning_ms", "planning_requests"))


def cold_points(output, env, releases, traces):
    samples = []
    plans = {}
    requests = []
    def observe(instant, method, target):
        target = urlsplit(target)
        query = parse_qs(target.query, keep_blank_values=True)
        bucket_path = len(target.path.strip("/").split("/")) <= 1
        list_v1 = set(query) <= {"prefix", "delimiter", "marker", "max-keys", "encoding-type"}
        listing = method == "GET" and bucket_path and ("list-type" in query or list_v1)
        requests.append((instant, "LIST" if listing else method, target.path, query.get("prefix", [""])[0]))

    log = output / "query.log"
    log.touch(exist_ok=True)
    with query_meter(env.get("AWS_ENDPOINT_URL", "http://127.0.0.1:9000"), observe_request=observe) as (proxy, counter):
        for index, (trace, run, status, _) in enumerate(traces):
            # Alternate the first release across traces. Each release has its own
            # cold gateway followed immediately by the same warm point lookup.
            for label in (list(releases) if index % 2 == 0 else list(reversed(releases))):
                release = releases[label]
                for mode in ("direct", "metered"):
                    settings = {"AWS_ENDPOINT_URL": proxy} if mode == "metered" else {}
                    with ExitStack() as stack, log.open() as metrics:
                        metrics.seek(0, 2)
                        Services(env, output, stack).start("query", TRAJECTORY_MEASURE_POINT_SCAN="1", **settings)
                        for phase in ("cold", "warm"):
                            before = counter()
                            requests.clear()
                            row = cli(env, "run", trace, run, "--release", release)
                            after = counter()
                            assert row["release"] == release
                            assert (row["node"]["source_ns"], row["node"]["trace_id"], row["node"]["run_id"],
                                    row["node"]["status"]) == ("native", trace, run, status)
                            records = [json.loads(line.removeprefix("point_scan_metrics ")) for line in metrics.readlines()
                                       if line.startswith("point_scan_metrics ")]
                            assert len(records) == 1 and f"R{records[0]['release']}" == release, records
                            record = records[0]
                            assert "ScalarIndexQuery" in record["plan"], record
                            plans.setdefault(label, record["plan"])
                            sample = dict(source_ns="native", trace_id=trace, run_id=run, cut=label, mode=mode, phase=phase)
                            if mode == "direct":
                                sample["planning_ms"] = record["planning_ms"]
                            else:
                                assert after["errors"] == before["errors"]
                                sample.update(planning_requests=sum(record["start_ns"] <= t <= record["ready_ns"]
                                                                    for t, _, _, _ in requests),
                                              get=sum(method == "GET" for _, method, _, _ in requests),
                                              head=sum(method == "HEAD" for _, method, _, _ in requests),
                                              list=sum(method == "LIST" for _, method, _, _ in requests),
                                              list_prefixes=[prefix for _, method, _, prefix in requests if method == "LIST"],
                                              objects=len({path for _, method, path, _ in requests if method != "LIST"}),
                                              response_bytes=after["bytes"] - before["bytes"])
                            samples.append(sample)

    summary = {}
    for phase in ("cold", "warm"):
        metrics = {}
        for name in ("planning_ms", "planning_requests", "get", "head", "list", "objects", "response_bytes"):
            values = {cut: distribution([s[name] for s in samples if s["phase"] == phase and s["cut"] == cut and name in s])
                      for cut in releases}
            small, large = (values[cut]["p95"] for cut in ("small", "large"))
            values["large_to_small_p95"] = round(large / small, 3) if small else None
            if name in ("planning_ms", "planning_requests"):
                values["within_2x"] = large <= 2 * small
            metrics[name] = values
        summary[phase] = metrics
    return dict(releases=releases, traces=len(traces), plans=plans, samples=samples, summary=summary,
                within_planning_budget=planning_budget(summary),
                planning_boundary="Gateway receipt-cut lookup through completed physical plan, before execution",
                cache="New query process per cold cell. Same process and point for warm. Shared PostgreSQL and MinIO.")
