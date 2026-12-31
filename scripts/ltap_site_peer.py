#!/usr/bin/env python3
"""Drive psql and S3 reads on the catalog host for the manual site test."""

from __future__ import annotations

import argparse
import hashlib
import json
import shlex
import subprocess
import time
from uuid import uuid4


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("host", help="SSH destination with psql, curl and sha256sum")
    parser.add_argument("database", help="isolated test database name")
    parser.add_argument("pg_port", type=int)
    parser.add_argument("s3_port", type=int)
    parser.add_argument("--psql", default="psql")
    parser.add_argument("--user", required=True)
    args = parser.parse_args()

    def run(command: str, stdin: str = "") -> str:
        return subprocess.run(
            ["ssh", "-o", "BatchMode=yes", "--", args.host, command],
            input=stdin,
            text=True,
            check=True,
            timeout=40,
            stdout=subprocess.PIPE,
        ).stdout.strip()

    def query(sql: str) -> str:
        return run(
            shlex.join(
                [
                    args.psql,
                    "-XqAt",
                    "-v",
                    "ON_ERROR_STOP=1",
                    "-h",
                    "127.0.0.1",
                    "-p",
                    str(args.pg_port),
                    "-U",
                    args.user,
                    "-d",
                    args.database,
                ]
            ),
            sql,
        )

    def wait(stage: str) -> None:
        deadline = time.monotonic() + 200
        while True:
            if (
                query("SELECT to_regclass('ltap_witness')")
                and query("SELECT stage FROM ltap_witness") == stage
            ):
                return
            if time.monotonic() > deadline:
                raise TimeoutError(stage)
            time.sleep(1)

    token = uuid4().hex
    wait("ready")
    result = query(f"""
      BEGIN;
      WITH claimed AS (
        UPDATE ltap_state SET epoch=epoch+1 WHERE id=1 AND version=2 AND epoch=1 AND head>0
        RETURNING epoch,head
      ), pinned AS (
        INSERT INTO ltap_pins SELECT '{token}',head,clock_timestamp()+interval '4 minutes' FROM claimed
        RETURNING cut
      )
      UPDATE ltap_witness SET stage='pinned' FROM claimed JOIN pinned ON head=cut RETURNING epoch;
      COMMIT;
    """)
    assert result == "2"
    wait("held")
    manifest = query(f"""SELECT body,sha FROM ltap_images JOIN ltap_pins USING(cut)
        WHERE token='{token}' AND expiry>clock_timestamp() AND cut<(SELECT head FROM ltap_state)""")
    body, sha = manifest.rsplit("|", 1)
    assert hashlib.sha256(body.encode()).hexdigest() == sha
    values, refs = json.loads(body)
    assert refs
    commands = ["set -eo pipefail"]
    for key, _, _ in refs.values():
        url = f"http://127.0.0.1:{args.s3_port}/ltap-restart/{key}"
        commands.append("curl -fsS --max-time 5 " + shlex.quote(url) + " | sha256sum")
    sums = run("bash -s", "\n".join(commands))
    assert [line.split()[0] for line in sums.splitlines()] == [r[2] for r in refs.values()]
    released = query(f"""
       BEGIN;
       SELECT epoch FROM ltap_state WHERE id=1 FOR UPDATE;
       DELETE FROM ltap_pins WHERE token='{token}' AND expiry>clock_timestamp() RETURNING cut;
       UPDATE ltap_witness SET stage='released';
       COMMIT;
    """)
    assert released.splitlines() == ["3", str(values["cut"])]
    wait("collected")
    assert query(f"SELECT count(*) FROM ltap_images WHERE cut={int(values['cut'])}") == "0"
    current = query("SELECT body,sha FROM ltap_images WHERE cut=(SELECT head FROM ltap_state)")
    newer, new_sha = current.rsplit("|", 1)
    assert hashlib.sha256(newer.encode()).hexdigest() == new_sha
    _, new_refs = json.loads(newer)
    (orphan,) = {r[0] for r in refs.values()} - {r[0] for r in new_refs.values()}
    url = f"http://127.0.0.1:{args.s3_port}/ltap-restart/{orphan}"
    assert run("curl -sS -o /dev/null -w '%{http_code}' " + shlex.quote(url)) == "404"
    print("Confirmed collected object missing", orphan)
    print("Verified", len(refs), "groups from cut", values["cut"], "on peer and released pin")


if __name__ == "__main__":
    main()
