"""Run Stage N against isolated real services and retain evidence for the exact candidate."""

import argparse
from contextlib import contextmanager
from datetime import datetime, timezone
import hashlib
import json
import os
from pathlib import Path
import platform
import shutil
import subprocess
import sys
import tempfile
import time
import uuid
from urllib.parse import urlsplit, urlunsplit
from lance_index_trials import record as index_trial_record, scored_record
from stage_b import BIN, ROOT, free_address, sql_admin
import stage_n_capture
from stage_e import write_json
from stage_l import hardware_renderer
from stage_f_live import MEDIAN_TARGET_MS, SAMPLES_PER_QUERY
from stage_f_ordered import PROFILE as ORDERED_PROFILE
from blueprint_bench import CHECKS as BLUEPRINT_CHECKS, PROFILE as BLUEPRINT_PROFILE

TESTS = Path(__file__).resolve().parent
REPORT = Path(os.environ.get("MVP_REPORT", ROOT / "doc/benchmarks/mvp-v0.5-local-qualification.json")).resolve()
G_SMOKE_REPORT = REPORT.with_name("stage-g-v0.5-smoke.json")
G_REPORT = REPORT.with_name("stage-g-v0.5-qualification.json")
WASM = ROOT / "viewer/wasm/target/wasm32-unknown-unknown/release/trajectory_viewer.wasm"
SERVICE_BINARIES = (
    "trajectory",
    "trajectory-ingest",
    "trajectory-writer",
    "trajectory-query",
    "trajectory-wal-replica",
    "trajectory-wal-archive",
    "trajectory-native-search-bench",
)
BUILD = [
    "cargo",
    "build",
    "--locked",
    "-p",
    "trajectory-ingest",
    "-p",
    "trajectory-writer",
    "-p",
    "trajectory-query",
    "-p",
    "trajectory-journal",
    "--bins",
]
MANIFEST = {
    "seed": 42,
    "F20": {
        "samples_per_query": SAMPLES_PER_QUERY,
        "concurrent_median_targets_ms": MEDIAN_TARGET_MS,
        "measurement": "CLI launch through complete pinned answer during publication",
    },
    "Q03": ORDERED_PROFILE,
    "blueprints": BLUEPRINT_PROFILE,
    "E14": {
        "seconds": 1800,
        "events_per_second": 1000,
        "expected_receipts": 18000,
        "expected_events": 1800000,
        "visibility_p95_ms_max": 5000,
        "history_multiplier_min": 10,
        "page_byte_ratio_p95_max": 2,
    },
    "E16": {"scale": 32, "clause_counts": [63, 64, 65], "oracle_mismatches_max": 0},
    "E17": {
        "causes": 2,
        "runs_per_cause": 24,
        "structural_false_group_rate_max": 0,
        "structural_missed_group_rate_max": 0,
        "measurement": "first request after process restart for each method; automatic diagnosis",
    },
    "E18": {
        "pairs": 5,
        "lost_max": 0,
        "misattributed_max": 0,
        "workload_cpu_increase_max_ms": 100,
        "transport_timing_delta_max_ms": 25,
    },
    "E19": {
        "cold_rounds_per_attempt": 10,
        "warm_rounds_per_attempt": 60,
        "response_comparison_ms": 1,
        "live_calls_max": 0,
        "measurement": "server recorded lookup and client loopback MCP round trip, cold and warm reported independently",
    },
    "E20": {
        "spans": 100000,
        "target_fps": 60,
        "frame_p95_max_ms": 16.8,
        "measurement": "180 requestAnimationFrame intervals; 60 Hz with browser timestamp precision, first page and complete layout measured on the client",
    },
    "smoke": {
        "stage_e_events": 4000,
        "stage_e_seconds": 4,
        "tenant_producers": 2,
        "rehearsal_events": 9600,
    },
}


def sha(path):
    with path.open("rb") as f:
        return hashlib.file_digest(f, "sha256").hexdigest()


def utc():
    return datetime.now(timezone.utc).isoformat()


def command(*args):
    return subprocess.check_output(args, cwd=ROOT, text=True).strip()


def lance_source():
    metadata = json.loads(command("cargo", "metadata", "--locked", "--offline", "--format-version", "1"))
    writer = next(p for p in metadata["packages"] if p["name"] == "trajectory-writer")
    node = next(n for n in metadata["resolve"]["nodes"] if n["id"] == writer["id"])
    engine = next(d["pkg"] for d in node["deps"] if d["name"] == "lance")
    package = next(p for p in metadata["packages"] if p["id"] == engine)
    pinned = command("git", "rev-parse", "HEAD:vendor/lance")
    if package["source"] is not None:
        raise ValueError(f"Stage N requires the pinned Lance checkout {pinned}")
    folder = Path(package["manifest_path"]).parent
    commit = command("git", "-C", str(folder), "rev-parse", "HEAD")
    dirty = bool(command("git", "-C", str(folder), "status", "--porcelain"))
    if commit != pinned or dirty:
        raise ValueError(f"Stage N requires clean Lance {pinned}, resolved {commit} (dirty={dirty})")
    return {"version": package["version"], "source": package["source"], "commit": commit, "dirty": dirty}


def build_profiles():
    output = command(*BUILD, "--message-format=json-render-diagnostics")
    expected = {name: "bin" for name in SERVICE_BINARIES}
    expected.update(lance="lib", lance_index="lib")
    profiles = {}
    for line in output.splitlines():
        artifact = json.loads(line)
        if artifact["reason"] != "compiler-artifact":
            continue
        target = artifact["target"]
        if expected.get(target["name"]) in target["kind"]:
            profiles[target["name"]] = artifact["profile"]
    missing = expected.keys() - profiles.keys()
    if missing:
        raise RuntimeError(f"Cargo did not report build profiles for {sorted(missing)}")
    return profiles


def identity(capture, profiles):
    files = [BIN / name for name in SERVICE_BINARIES] + [
        WASM,
        ROOT / "tools/capture/collect.py",
        ROOT / "tools/capture/process.bt",
        ROOT / "Cargo.lock",
        ROOT / "Cargo.toml",
        ROOT / ".gitmodules",
        ROOT / "tools/capture/aya/Cargo.lock",
        TESTS / "blueprint_bench.py",
        TESTS / "fact_identity_bench.py",
        TESTS / "arena_profile.py",
        TESTS / "operator_bench.py",
        TESTS / "nvme_trial.py",
        TESTS / "stage_m.py",
        TESTS / "lance_index_trials.py",
        TESTS / "stage_n_capture.py",
        ROOT / "crates/trajectory-writer/examples/pruning_trial.rs",
        ROOT / "crates/trajectory-writer/examples/row_mapping_trial.rs",
        ROOT / "crates/trajectory-writer/examples/scalar_range_trial.rs",
        TESTS / "query_experiments.py",
        TESTS / "query_feedback.py",
        TESTS / "query_lookup.py",
        TESTS / "query_payload_bindings.py",
        TESTS / "query_documents.py",
        TESTS / "query_stats.py",
        TESTS / "query_activity.py",
        TESTS / "query_views.py",
        TESTS / "query_monitor.py",
        TESTS / "query_stream_dependencies.py",
        TESTS / "query_profiles.py",
        TESTS / "query_threads.py",
        TESTS / "query_tree.py",
        TESTS / "query_adjacency.py",
        TESTS / "query_links.py",
        TESTS / "stage_e.py",
        TESTS / "stage_e_meter.py",
        TESTS / "stage_f_live.py",
        TESTS / "stage_f_scale.py",
        TESTS / "stage_g_bench.py",
        TESTS / "stage_f.py",
        TESTS / "stage_f_ordered.py",
        TESTS / "stage_f_point.py",
        TESTS / "stage_g.py",
        TESTS / "stage_h.py",
        TESTS / "stage_l.py",
        TESTS / "browser.mjs",
        TESTS / "step39_control.py",
        *[TESTS / f"step{step}.py" for step in range(32, 41)],
        ROOT / "viewer/app.js",
        ROOT / "viewer/gpu.js",
        ROOT / "viewer/wasm/Cargo.lock",
    ]
    worker = stage_n_capture.identity() if capture else None
    files += list((ROOT / "dev/capture").glob("*")) + list(
        (ROOT / "tools/capture").glob("*.bt")
    )
    return {
        "commit": command(
            "git",
            "log",
            "-1",
            "--format=%H",
            "--",
            ".gitmodules",
            "vendor/lance",
            "Cargo.toml",
            "Cargo.lock",
            "Makefile",
            "dev",
            "crates",
            "tools",
            "viewer",
            "compose.yaml",
        ),
        "sha256": {
            str(Path("target/debug") / p.name if p.parent == BIN else p.relative_to(ROOT)): sha(p)
            for p in sorted(set(files))
        },
        "lance": lance_source(),
        "collector_image": worker["image"] if worker else None,
        "capture_worker": worker,
        "kernel": platform.release(),
        "rust": command("rustc", "--version"),
        "cargo_profiles": profiles,
    }


def oracle_digest(value):
    return hashlib.sha256(
        json.dumps(value, sort_keys=True, separators=(",", ":")).encode()
    ).hexdigest()


class Run:
    def __init__(self, mode, base):
        self.mode = mode
        self.out = Path(tempfile.mkdtemp(prefix=mode + "-", dir=base)).resolve()
        os.chmod(self.out, 0o755)
        self.data = {
            "started": utc(),
            "directory": str(self.out),
            "manifest": MANIFEST,
            "operations": {},
            "verdict": "running",
        }
        self.env = {
            **os.environ,
            "TOKIO_WORKER_THREADS": "4",
            "MALLOC_ARENA_MAX": "4",
            "MVP_STAGE_G_REPORT": str(self.out / "stage-g-benchmark.json"),
            "STAGE_E_DIR": str(self.out),
        }
        self.save()

    def save(self):
        write_json(self.out / "run.json", self.data)

    def step(self, name, args, json_output=False, **settings):
        if name in ("E18", "E28", "bench-E28") and os.environ.get("MVP_CAPTURE_HOST"):
            args = stage_n_capture.worker_command(
                Path(args[1]).name, *args[2:], repeats=settings.get("CAPTURE_REPEATS")
            )
        args = list(map(str, args))
        log = self.out / (name + ".log")
        row = {"command": args, "log": str(log), "utc": utc()}
        self.data["operations"][name] = row
        print(f"{self.mode} · {name}", flush=True)
        start = time.monotonic()
        with log.open("w") as stream:
            proc = subprocess.run(
                args,
                cwd=ROOT,
                env={**self.env, **settings},
                stdout=stream,
                stderr=subprocess.STDOUT,
            )
        row.update(
            elapsed_s=time.monotonic() - start, exit=proc.returncode, sha256=sha(log)
        )
        self.save()
        if proc.returncode:
            print(log.read_text(errors="replace")[-3500:], file=sys.stderr)
            raise RuntimeError(f"{name} exited {proc.returncode}. See {log}")
        if json_output:
            row["result"] = json.loads(log.read_text().splitlines()[-1])
            row["result_sha256"] = oracle_digest(row["result"])
            self.save()
            return row["result"]

    @contextmanager
    def infra(self):
        services = self.env.get("MVP_SERVICES", "compose")
        if services == "existing":
            # Stage E counts all commits in its database. Give this run its own
            # database on the supplied server and use only the generated name for cleanup.
            admin = self.env["DATABASE_URL"]
            parts = urlsplit(admin)
            endpoint = urlsplit(self.env["AWS_ENDPOINT_URL"])
            if endpoint.scheme != "http" or endpoint.hostname != "127.0.0.1" or not endpoint.port:
                raise ValueError("existing services require the local qualification MinIO endpoint")
            name = "trajectory_mvp_" + uuid.uuid4().hex
            sql_admin(admin, "CREATE DATABASE " + name)
            try:
                self.env.update(DATABASE_URL=urlunsplit(parts._replace(path="/" + name)),
                                MINIO_PORT=str(endpoint.port))
                self.data["services"] = {"mode": services, "database": name}
                self.step("bucket", [sys.executable, "dev/check_minio.py"])
                yield
            finally:
                sql_admin(admin, "DROP DATABASE " + name)
            return
        if services != "compose":
            raise ValueError("MVP_SERVICES must be compose or existing")
        self.env["STAGE_E_MINIO_VERSION"] = "RELEASE.2025-10-15T17-29-55Z"
        pg, store = (free_address().rsplit(":", 1)[1] for _ in range(2))
        while pg == store:
            store = free_address().rsplit(":", 1)[1]
        self.env.update(
            POSTGRES_PORT=pg,
            MINIO_PORT=store,
            DATABASE_URL=f"postgres://trajectory:trajectory-local@127.0.0.1:{pg}/trajectory",
            AWS_ENDPOINT_URL="http://127.0.0.1:" + store,
        )
        for name in ("pgdata", "minio-data"):
            (self.out / name).mkdir()
        compose = [
            "docker",
            "compose",
            "-p",
            "trajectory-m-" + uuid.uuid4().hex[:12],
            "-f",
            "compose.yaml",
            "-f",
            "dev/compose.stage-e.yaml",
        ]
        try:
            self.step(
                "infra",
                [*compose, "up", "--build", "--detach", "--wait", "postgres", "minio"],
            )
            self.step("bucket", [sys.executable, "dev/check_minio.py"])
            yield
        finally:
            self.step("shutdown", [*compose, "down", "--volumes"])

    def fixtures(self, scaled):
        settings = [
            ("E16", "h", {"WITNESS_SCALE": str(MANIFEST["E16"]["scale"])}),
            (
                "E17",
                "i",
                {"GROUPING_PER_CAUSE": str(MANIFEST["E17"]["runs_per_cause"])},
            ),
            ("E18", "j", {"CAPTURE_REPEATS": str(MANIFEST["E18"]["pairs"])}),
            (
                "E19",
                "k",
                {
                    "REPLAY_REPEATS": str(MANIFEST["E19"]["warm_rounds_per_attempt"]),
                    "REPLAY_COLD_ROUNDS": str(
                        MANIFEST["E19"]["cold_rounds_per_attempt"]
                    ),
                },
            ),
            ("E20", "l", {"VIEWER_SPANS": str(MANIFEST["E20"]["spans"])}),
        ]
        failures = []
        for check, stage, env in settings:
            if check == "E18" and self.data["candidate"]["collector_image"] is None:
                self.data["operations"][check] = {"verdict": "unavailable", "reason": "capture image unavailable"}
                self.data.setdefault("open_gates", []).append(f"{check} requires the Linux capture runner")
                continue
            try:
                result = self.step(
                    check,
                    [sys.executable, TESTS / ("stage_" + stage + ".py")],
                    True,
                    **(env if scaled else {}),
                )
                if (
                    scaled
                    and check == "E20"
                    and result["frame_time_ms"]["p95"]
                    > MANIFEST[check]["frame_p95_max_ms"]
                ):
                    raise ValueError(
                        f"viewer frame time P95 {result['frame_time_ms']['p95']} ms"
                    )
                self.data["operations"][check]["verdict"] = "passed"
                if check == "E16" and not scaled:
                    self.data["query_families"]["Q04"] = result["Q04"]
                if check == "E19":
                    self.data["operations"][check]["sub_ms_comparison"] = {
                        cls: v["p95"] < 1
                        for cls, v in result["recorded_response_ms"].items()
                    }
            except Exception as exc:
                self.data["operations"][check].update(verdict="failed", error=str(exc))
                failures.append(str(exc))
            self.save()
        return failures

    def recovery(self):
        self.step(
            "historical-fixture",
            [
                "cargo",
                "build",
                "--locked",
                "-p",
                "trajectory-writer",
                "--example",
                "legacy_latency_fixture",
            ],
        )
        self.step("build-fault", [*BUILD, "--features", "trajectory-model/crash-tests"])
        faults = self.out / "fault-bin"
        faults.mkdir()
        for name in ("trajectory-ingest", "trajectory-writer"):
            shutil.copyfile(BIN / name, faults / name)
            (faults / name).chmod(0o755)
        self.step("build-normal", BUILD)
        self.step(
            "recovery", [sys.executable, TESTS / "stage_m_recovery.py", faults], True
        )

    def smoke(self):
        self.step(
            "segment",
            [
                sys.executable,
                TESTS / "stage_e.py",
                "--output",
                self.out / "measurement",
                "--seconds",
                "4",
            ],
        )
        result = json.loads((self.out / "measurement/results.json").read_bytes())
        assert (result["verified_events"], result["acknowledged_batches"]) == (4000, 40)
        self.data["segment"] = {
            k: result[k]
            for k in (
                "verified_events",
                "acknowledged_batches",
                "ack_ms",
                "publication",
                "final_release",
                "host",
                "evidence",
            )
        }
        self.step(
            "stage-g",
            [
                sys.executable,
                TESTS / "stage_g.py",
                "--output",
                self.out / "stage-g.json",
            ],
        )
        self.data["stage_g_fixtures"] = json.loads(
            (self.out / "stage-g.json").read_bytes()
        )
        write_json(
            G_SMOKE_REPORT,
            {
                "candidate": self.data["candidate"],
                "smoke_verdict": "passed",
                "fixtures": self.data["stage_g_fixtures"],
                "scored_benchmarks": "pending",
            },
        )
        self.data["stage_g"] = {
            "path": os.path.relpath(G_SMOKE_REPORT, ROOT),
            "sha256": sha(G_SMOKE_REPORT),
        }
        self.step("probe", ["make", "test-stage-d"])
        ordered_report = self.out / "query-ordered.json"
        self.step("build-row-map-probe", ["cargo", "build", "--locked", "-p", "trajectory-writer",
                                          "--example", "row_mapping_trial"])
        self.step("indexed-investigation", [sys.executable, TESTS / "stage_f.py", "--verify-row-remap",
                                           "--query-report", ordered_report])
        self.data["query_families"] = {
            "Q01": self.step("point-and-batch-lookup", [sys.executable, TESTS / "query_lookup.py"], True),
            "Q02": self.step("causal-replay-tree", [sys.executable, TESTS / "query_tree.py"], True),
            "Q03": json.loads(ordered_report.read_bytes()),
            "Q08": self.step("thread-membership", [sys.executable, TESTS / "query_threads.py"], True),
            "Q09": self.step("grouped-statistics", [sys.executable, TESTS / "query_stats.py"], True),
            "Q15": self.step("versioned-monitor", [sys.executable, TESTS / "query_monitor.py"], True),
            "Q13": self.step("saved-views-and-facets", [sys.executable, TESTS / "query_views.py"], True),
            "Q12": self.step("user-activity", [sys.executable, TESTS / "query_activity.py"], True),
            "Q10": self.step("experiment-comparison", [sys.executable, TESTS / "query_experiments.py"], True)
        }
        self.data["query_families"]["Q01"]["payload_bindings"] = self.step(
            "pinned-payload-bindings", [sys.executable, TESTS / "query_payload_bindings.py"], True)
        self.data["query_families"]["Q02"]["adjacency"] = self.step(
            "typed-edge-traversal", [sys.executable, TESTS / "query_adjacency.py"], True)
        self.data["query_families"]["Q02"]["links"] = self.step(
            "cross-trace-links", [sys.executable, TESTS / "query_links.py"], True)
        self.data["query_families"]["Q10"]["feedback_index"] = self.step(
            "typed-feedback", [sys.executable, TESTS / "query_feedback.py"], True)
        self.data["query_families"]["Q15"]["stream_repair"] = self.step(
            "stream-repair-dependencies", [sys.executable, TESTS / "query_stream_dependencies.py"], True)
        self.data["query_families"]["Q03"]["cross_project"] = self.data["stage_g_fixtures"]["E10"]
        documents = self.step("document-predicates", [sys.executable, TESTS / "query_documents.py"], True,
                              TRAJECTORY_REQUIRE_DOCUMENT_INDEX="1")
        self.data["query_families"].update({family: documents[family] for family in ("Q05", "Q06", "Q07")})
        self.data["fragment_pruning"] = self.step(
            "fragment-pruning", ["cargo", "run", "--quiet", "--locked", "-p", "trajectory-writer",
                                 "--example", "pruning_trial"], True)
        self.data["scalar_ranges"] = self.step(
            "typed-scalar-ranges", ["cargo", "run", "--quiet", "--locked", "-p", "trajectory-writer",
                                    "--example", "scalar_range_trial"], True)
        self.recovery()
        self.step(
            "distributed",
            [sys.executable, TESTS / "stage_m_rehearsal.py", self.out / "rehearsal"],
            True,
        )
        self.step(
            "blueprint-unit",
            [
                "cargo",
                "test",
                "--locked",
                "--lib",
                *[
                    flag
                    for name in (
                        "trajectory-journal",
                        "trajectory-trace",
                        "trajectory-query",
                        "trajectory-writer",
                        "trajectory-ingest",
                    )
                    for flag in ("-p", name)
                ],
            ],
        )
        profiles = self.step("query-profiles", [sys.executable, TESTS / "query_profiles.py"], True)
        self.data["query_families"].update(profiles["disabled"])
        failures = self.fixtures(False)
        families = self.data["query_families"]
        expected = {f"Q{n:02}" for n in range(1, 17)}
        if set(families) != expected:
            failures.append(f"query coverage mismatch: {sorted(expected.symmetric_difference(families))}")
        for family, evidence in families.items():
            if family not in profiles["disabled"]:
                evidence["profile"] = {
                    "Q01": "CORE and OBSERVABILITY", "Q02": "CORE and OBSERVABILITY",
                    "Q03": "CORE and OBSERVABILITY",
                }.get(family, "OBSERVABILITY")
        failures.extend(self.blueprint_smoke())
        return failures

    def blueprint_smoke(self):
        failures = []
        results = {}
        for number in range(32, 41):
            check = f"E{number - 11}"
            if check == "E28" and self.data["candidate"]["collector_image"] is None:
                results[check] = {"verdict": "unavailable", "reason": "four-stack capture image unavailable"}
                self.data.setdefault("open_gates", []).append(f"{check} requires the Linux capture runner")
                continue
            try:
                result = self.step(
                    check,
                    [sys.executable, TESTS / f"step{number}.py"],
                    True,
                    TRAJECTORY_FAULT_BIN=str(self.out / "fault-bin"),
                )
                if result["check"] != check:
                    raise RuntimeError(f"unexpected smoke result for {check}")
                results[check] = {"verdict": "passed", "result": result}
            except (RuntimeError, ValueError, KeyError) as error:
                results[check] = {"verdict": "failed", "error": str(error)}
                failures.append(str(error))
        self.data["index_requirements"] = index_trial_record(
            results, self.data.get("query_families", {}), self.data.get("fragment_pruning"),
            self.data.get("scalar_ranges"))
        self.data["blueprints"] = results
        self.save()
        return failures

    def bench(self, smoke_requirements):
        failures = []
        for name, cmd in [
            ("baseline-a", ["make", "test"]),
            ("baseline-b", ["make", "test-stage-b"]),
            ("baseline-c", ["make", "test-stage-c"]),
            ("baseline-f", ["make", "test-stage-f"]),
        ]:
            try:
                self.step(name, cmd)
            except RuntimeError as exc:
                failures.append(str(exc))
        self.step("build-normal", BUILD)
        candidate = self.data["candidate"]
        assert identity(candidate["collector_image"] is not None, candidate["cargo_profiles"]) == candidate, (
            "normal candidate changed after fault testing"
        )
        ordered = self.out / "stage-f-ordered.json"
        try:
            self.step("ordered-first-page", [sys.executable, TESTS / "stage_f_ordered.py", "--output", ordered])
        except RuntimeError as exc:
            failures.append(str(exc))
        if ordered.exists():
            data = json.loads(ordered.read_bytes())
            self.data["ordered_first_page"] = {
                "sha256": sha(ordered), "path": str(ordered),
                "within_read_budget": data.get("within_read_budget", False),
                "cold_p95_byte_ratio": data.get("primary_cold_p95_byte_ratio"),
                "history_multiplier": data["history_rows"]["large"] / data["history_rows"]["small"],
            }
        try:
            self.step(
                "stage-g",
                ["make", "bench-stage-g"],
                MVP_CANDIDATE_COMMIT=self.data["candidate"]["commit"],
            )
        except RuntimeError as exc:
            failures.append(str(exc))
        scored_g = self.out / "stage-g-benchmark.json"
        if scored_g.exists():
            g = json.loads(scored_g.read_bytes())
            assert g["commit"] == self.data["candidate"]["commit"]
            g.update(
                baseline={
                    k: v
                    for k, v in self.data["operations"].items()
                    if k.startswith("baseline-")
                },
                manifest=MANIFEST["E14"],
                raw_directory=str(self.out),
                stage_g_command=["make", "bench-stage-g"],
            )
            scale = g["checks"]["E14"].get("scale", {})
            point = scale.get("point_lookup")
            if point is None:
                failures.append("I02 tenfold-history point-planning measurement missing")
            else:
                self.data["point_lookup"] = {
                    "within_planning_budget": point["within_planning_budget"],
                    "history_multiplier": scale["history_multiplier"],
                    "traces": point["traces"], "summary": point["summary"],
                }
                if scale["history_multiplier"] < 10 or point["traces"] != 21 or not point["within_planning_budget"]:
                    failures.append("I02 miss on the tenfold-history point-planning workload")
            write_json(G_REPORT, g)
            self.data["stage_g"] = {
                "path": os.path.relpath(G_REPORT, ROOT),
                "sha256": sha(G_REPORT),
                "segment": g["checks"]["E14"]["segment"],
            }
        failures += self.fixtures(True)
        comparisons = {}
        for check in BLUEPRINT_CHECKS:
            try:
                result = self.step(
                    "bench-" + check,
                    [sys.executable, TESTS / "blueprint_bench.py", "--check", check],
                    True,
                )
                if (
                    result["check"] != check
                    or not result["scored"]
                    or result["profile"] != BLUEPRINT_PROFILE
                ):
                    raise RuntimeError(f"mismatched benchmark workload for {check}")
                comparisons[check] = {
                    "verdict": "measured",
                    "results": result["results"],
                }
            except (RuntimeError, ValueError, KeyError) as error:
                comparisons[check] = {"verdict": "failed", "error": str(error)}
                failures.append(str(error))
        self.data["comparisons"] = comparisons
        matrix, gates = scored_record(
            smoke_requirements, self.data.get("point_lookup"), self.data.get("ordered_first_page"))
        self.data["index_requirements"] = matrix
        if (
            comparisons.get("E21", {}).get("results", {}).get("independent_nvme_loss")
            != "verified"
        ):
            gates.append("E21 independent NVMe node and disk retirement")
        graphics = comparisons.get("E29", {}).get("results", {}).get("variants", [])
        for arm in graphics:
            if arm["variant"] == "canvas":
                continue
            data = arm["measurements"]
            if not hardware_renderer(arm["variant"], data.get("renderer", {})):
                gates.append(f"E29 {arm['variant']} hardware GPU")
            if data.get("frame_time_ms", {}).get("p95", float("inf")) > MANIFEST["E20"]["frame_p95_max_ms"]:
                gates.append(f"E29 {arm['variant']} 60 FPS frame budget")
        self.data["open_gates"] = gates
        self.save()
        return failures


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("phase", choices=["smoke", "bench", "manifest"])
    phase = parser.parse_args().phase
    if phase == "manifest":
        public = {"profile": BLUEPRINT_PROFILE, "checks": BLUEPRINT_CHECKS, "qualification": MANIFEST}
        print(json.dumps(public, indent=2))
        return
    base = Path(
        os.environ.get("MVP_RUN_DIR", str(Path.home() / ".local/state/agent-trace/mvp"))
    ).resolve()
    base.mkdir(parents=True, exist_ok=True)
    profiles = build_profiles()
    subprocess.run(["make", "viewer-wasm"], cwd=ROOT, check=True)
    remote_capture = bool(os.environ.get("MVP_CAPTURE_HOST"))
    capture = remote_capture or shutil.which("docker") is not None
    if capture and not remote_capture:
        subprocess.run(["make", "capture-image"], cwd=ROOT, check=True)
        subprocess.run(["bash", "tools/capture/fixtures/build.sh"], cwd=ROOT, check=True)
    candidate = identity(capture, profiles)
    previous = json.loads(REPORT.read_bytes()) if REPORT.is_file() else {}
    report = (
        previous if previous.get("candidate") == candidate else {"candidate": candidate}
    )
    if phase == "bench":
        smoke = report.get("smoke", {})
        if smoke.get("verdict") != "passed" or any(
            smoke.get("blueprints", {}).get(k, {}).get("verdict") != "passed"
            for k in BLUEPRINT_CHECKS
        ):
            raise SystemExit(
                "Run make smoke-mvp on these exact artifacts before scoring benchmarks"
            )
    phases = [phase]
    for phase in phases:
        run = Run(phase, base)
        run.data["candidate"] = candidate
        if phase == "smoke":
            report["bench"] = {
                "verdict": "pending",
                "reason": "scored benchmarks have not run on this candidate",
            }
        report[phase] = run.data
        report["verdict"] = "running"
        REPORT.parent.mkdir(parents=True, exist_ok=True)
        write_json(REPORT, report)
        try:
            with run.infra():
                failures = run.smoke() if phase == "smoke" else run.bench(report["smoke"].get("index_requirements", {}))
                if failures:
                    raise RuntimeError(" | ".join(failures))
                assert candidate == identity(capture, profiles), "candidate artifacts changed"
            if run.data.get("open_gates"):
                run.data["verdict"] = "qualification open"
                report["verdict"] = (
                    f"{phase} qualification open: " + ", ".join(run.data["open_gates"])
                )
                raise SystemExit(
                    "qualification open: " + ", ".join(run.data["open_gates"])
                )
            run.data["verdict"] = "passed"
            report["verdict"] = (
                "passed"
                if phase == "bench"
                else "smoke passed; local benchmarks pending"
            )
        except SystemExit:
            raise
        except BaseException as exc:
            run.data.update(verdict="failed", error=str(exc))
            report["verdict"] = "failed"
            raise
        finally:
            run.data["finished"] = utc()
            run.save()
            write_json(REPORT, report)
        print(f"{phase} passed · {REPORT}", flush=True)


if __name__ == "__main__":
    if not __debug__:
        raise SystemExit("qualification requires Python assertions")
    main()
