"""Create the local bucket and exercise conditional writes against its S3 endpoint."""

import hashlib
import os
import subprocess
import tempfile
import uuid
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from typing import NamedTuple


class Response(NamedTuple):
    status: int
    etag: str
    body: bytes


def request(method, url, body=b"", condition=None):
    digest = hashlib.sha256(body).hexdigest()
    command = [
        "curl", "--silent", "--show-error", "--max-time", "15",
        "--aws-sigv4", "aws:amz:us-east-1:s3", "--user", "trajectory:trajectory-local",
        "--request", method, "--header", f"x-amz-content-sha256: {digest}",
        "--write-out", "%{http_code}\n%header{etag}",
    ]
    if method == "PUT":
        command.extend(["--data-binary", "@-"])
    if condition:
        command.extend(["--header", condition])
    with tempfile.TemporaryDirectory() as folder:
        output = Path(folder) / "response"
        response = subprocess.run(
            [*command, "--output", str(output), url], input=body, capture_output=True,
        )
        if response.returncode:
            raise RuntimeError(response.stderr.decode())
        status, etag = response.stdout.decode().split("\n", 1)
        return Response(int(status), etag.strip(), output.read_bytes())


def require(result, status):
    if result.status != status:
        raise RuntimeError(f"Expected HTTP {status}, received {result!r}")
    return result


def main():
    port = int(os.environ.get("MINIO_PORT", 9000))
    bucket = f"http://127.0.0.1:{port}/trajectory"
    created = request("PUT", bucket)
    if created.status != 409 or b"<Code>BucketAlreadyOwnedByYou</Code>" not in created.body:
        require(created, 200)
    key = f"{bucket}/stage-a-probes/{uuid.uuid4()}"
    try:
        candidates = (b"first writer", b"second writer")
        with ThreadPoolExecutor(max_workers=2) as pool:
            results = list(pool.map(
                lambda data: request("PUT", key, data, "If-None-Match: *"), candidates,
            ))
        if sorted(result.status for result in results) != [200, 412]:
            raise RuntimeError(f"Conditional create did not select a single writer: {results!r}")
        winner = next(i for i, result in enumerate(results) if result.status == 200)
        old_etag = results[winner].etag
        if not old_etag or require(request("GET", key), 200).body != candidates[winner]:
            raise RuntimeError("The winning conditional write could not be read back")
        require(request("PUT", key, b"updated", f"If-Match: {old_etag}"), 200)
        require(request("PUT", key, b"stale", f"If-Match: {old_etag}"), 412)
        if require(request("GET", key), 200).body != b"updated":
            raise RuntimeError("The stale writer replaced the accepted value")
    finally:
        require(request("DELETE", key), 204)
    print("MinIO passed conditional create, update, stale-write rejection, and readback.")


if __name__ == "__main__":
    main()
