"""Observe an operator-managed NVMe retirement during the opt-in scored trial.

TRAJECTORY_NVME_TRIAL points to JSON with replicas (three URLs), coordination_dir
and optional timeout_s. The run writes a fresh challenge directory. Following
the ready marker, the infrastructure operator retires replica zero and its disk
and writes retired.json containing the challenge, old replica UUID, NVMe serials
and an infrastructure operation ID. After archive.json appears, the operator
provisions an empty replacement at the same address. This runner only observes
identities, receipts and physical reads.
"""

import json
import os
from pathlib import Path
import tempfile
import time
from urllib.request import Request, urlopen
from uuid import uuid4


class Trial:
    def __init__(self, path):
        config = json.loads(Path(path).read_text())
        self.peers = config["replicas"]
        assert len(self.peers) == len(set(self.peers)) == 3
        self.timeout = config.get("timeout_s", 1800)
        self.token = os.environ["TRAJECTORY_WAL_TOKEN"]
        self.settings = {
            "TRAJECTORY_JOURNAL": "nvme",
            "TRAJECTORY_WAL_REPLICAS": ",".join(self.peers),
            "TRAJECTORY_WAL_TOKEN": self.token,
        }
        root = Path(config["coordination_dir"])
        root.mkdir(parents=True, exist_ok=True)
        self.directory = Path(tempfile.mkdtemp(prefix="nvme-", dir=root))
        self.nonce = uuid4().hex
        self.start = [self.identity(p) for p in self.peers]
        assert (
            len({v["boot_id"] for v in self.start})
            == len({v["replica"] for v in self.start})
            == 3
        )
        disks = [set(v["nvme_serials"]) for v in self.start]
        assert all(disks) and all(
            not (d & other) for i, d in enumerate(disks) for other in disks[i + 1 :]
        )

    def identity(self, peer):
        req = Request(
            peer.rstrip("/") + "/v1/identity",
            headers={"Authorization": "Bearer " + self.token},
        )
        with urlopen(req, timeout=4) as response:
            return json.load(response)

    def marker(self, name, body):
        tmp = self.directory / (name + ".tmp")
        tmp.write_text(json.dumps(body, sort_keys=True))
        tmp.replace(self.directory / name)

    def loss(self, receipt_digest):
        victim = self.start[0]
        self.marker(
            "ready.json",
            {
                "challenge": self.nonce,
                "original": self.start,
                "receipt_digest": receipt_digest,
            },
        )
        deadline = time.monotonic() + self.timeout
        while not (self.directory / "retired.json").is_file():
            if time.monotonic() > deadline:
                raise TimeoutError("waiting for operator disk retirement evidence")
            time.sleep(1)
        record = json.loads((self.directory / "retired.json").read_text())
        assert (
            record["challenge"] == self.nonce and record["replica"] == victim["replica"]
        )
        assert (
            sorted(record["nvme_serials"]) == victim["nvme_serials"]
            and record["operation_id"]
        )
        try:
            self.identity(self.peers[0])
        except OSError:
            pass
        else:
            raise AssertionError("retired replica still available during recovery")
        assert [self.identity(p) for p in self.peers[1:]] == self.start[1:]
        self.attestation = record

    def replacement(self):
        self.marker("archive.json", {"challenge": self.nonce, "verified": True})
        deadline = time.monotonic() + self.timeout
        while time.monotonic() < deadline:
            try:
                replacement = self.identity(self.peers[0])
            except OSError:
                time.sleep(1)
                continue
            serials = set(replacement["nvme_serials"])
            if (
                serials
                and replacement["replica"] not in {v["replica"] for v in self.start}
                and all(not serials.intersection(v["nvme_serials"]) for v in self.start)
            ):
                return {
                    "identities": self.start,
                    "operator_retirement": self.attestation,
                    "replacement": replacement,
                }
            time.sleep(1)
        raise TimeoutError("waiting for distinct replacement replica and NVMe disk")
