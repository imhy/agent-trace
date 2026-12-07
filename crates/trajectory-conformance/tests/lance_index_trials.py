"""Run the three named Lance trials on one build and retain their reference comparisons."""
import argparse
import hashlib
import json
from pathlib import Path
import subprocess
import sys

from stage_b import BIN, ROOT

TESTS = Path(__file__).resolve().parent
TRIALS = {"E22": "step33.py", "E25": "step36.py", "E27": "step38.py"}
BINARIES = ("trajectory", "trajectory-ingest", "trajectory-writer", "trajectory-query", "trajectory-wal-replica")


def record(results):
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
    return entries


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
            "fixtures_sha256": {name: sha(TESTS / name) for name in TRIALS.values()}}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--cargo-config", help="Cargo source override for a local engine trial")
    args = parser.parse_args()
    config = ["--config", args.cargo_config] if args.cargo_config else []
    subprocess.run(["cargo", *config, "build", "--workspace", "--bins", "--locked"], cwd=ROOT, check=True)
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
    if before != candidate(config):
        raise RuntimeError("candidate changed during index qualification")
    print(json.dumps({"candidate": before, "trials": results, "index_requirements": record(results)}, sort_keys=True))
    return int(any(v["verdict"] != "passed" for v in results.values()))


if __name__ == "__main__":
    sys.exit(main())
