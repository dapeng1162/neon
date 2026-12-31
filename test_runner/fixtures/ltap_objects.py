"""Disposable persistent S3 for LTAP tests."""

from __future__ import annotations

import os
import signal
import subprocess
from contextlib import contextmanager
from typing import TYPE_CHECKING

import boto3
from botocore.config import Config

from fixtures.utils import wait_until

if TYPE_CHECKING:
    from collections.abc import Iterator
    from pathlib import Path

BUCKET = "ltap-restart"


@contextmanager
def objects(
    directory: Path, ports: dict[str, int], create: bool
) -> Iterator[subprocess.Popen[bytes]]:
    args = [
        os.environ["LTAP_WEED"],
        "server",
        "-ip=127.0.0.1",
        "-ip.bind=127.0.0.1",
        "-dir=.",
        "-s3",
        "-s3.ip.bind=127.0.0.1",
        "-s3.iam=false",
        "-master.telemetry=false",
        "-master.electionTimeout=1s",
        "-volume.max=16",
        "-master.volumeSizeLimitMB=128",
        *[f"-{k}={v}" for k, v in ports.items()],
    ]
    with (directory / "service.log").open("ab") as log:
        proc = subprocess.Popen(
            args,
            cwd=directory,
            stdout=log,
            stderr=subprocess.STDOUT,
            env={"HOME": str(directory), "PATH": os.defpath},
        )
        try:
            s3 = boto3.client(
                "s3",
                endpoint_url=f"http://127.0.0.1:{ports['s3.port']}",
                region_name="us-east-1",
                aws_access_key_id="test",
                aws_secret_access_key="test",
                config=Config(connect_timeout=1, read_timeout=3, retries={"max_attempts": 0}),
            )

            def ready() -> None:
                assert proc.poll() is None
                buckets = {b["Name"] for b in s3.list_buckets()["Buckets"]}
                if create and BUCKET not in buckets:
                    s3.create_bucket(Bucket=BUCKET)
                s3.head_bucket(Bucket=BUCKET)

            wait_until(ready, timeout=35, interval=0.25)
            s3.close()
            yield proc
            assert proc.poll() is None
        finally:
            proc.kill()
            assert proc.wait(timeout=10) == -signal.SIGKILL
