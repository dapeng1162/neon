"""Relocate a converter on an isolated, trust-only test network."""

from __future__ import annotations

import json
import os
import platform
import sys
from collections import Counter
from contextlib import ExitStack, closing
from pathlib import Path
from tempfile import TemporaryDirectory
from typing import Any
from urllib.parse import urlsplit

from psycopg2.extensions import parse_dsn

from fixtures.common_types import TenantId, TimelineId
from fixtures.ltap_incremental import scanner_path
from fixtures.ltap_service import Connections, Service, Store, digest


def handoff(first: Service) -> dict[str, Any]:
    """Copy only IDs and loopback ports. Keep native paths and DSNs local."""
    worker = first.worker
    config = Connections.capture(worker)
    store = first.catalog
    if config.branch != "main" or config.unsharded:
        raise ValueError("expected sharded main")
    ports = [
        int(parse_dsn(store.dsn)["port"]),
        urlsplit(store.endpoint).port,
        int(parse_dsn(config.dsn)["port"]),
        urlsplit(config.controller_api).port,
    ]
    for pg, http in config.owners.values():
        ports.extend([pg, http])
    for _, pg, http in config.members:
        ports.extend([pg, http])
    return dict(
        ports=ports,
        owners=list(config.owners),
        members=[node for node, _, _ in config.members],
        tenant=str(config.initial_tenant),
        timeline=str(worker.timeline),
        registration=digest(store.source.encode()),
    )


def takeover(data: dict[str, Any]) -> None:
    ports, owners, members = data["ports"], data["owners"], data["members"]
    if (
        len(owners) != 2
        or not members
        or any(type(node) is not int for node in owners + members)
        or len(set(owners)) != len(owners)
        or len(set(members)) != len(members)
        or len(ports) != 4 + 2 * (len(owners) + len(members))
        or any(type(port) is not int or not 1024 <= port <= 65535 for port in ports)
        or len(set(ports)) != len(ports)
    ):
        raise ValueError("invalid loopback endpoints")

    db, s3, pg, controller, *nodes = ports
    store = Store(f"host=127.0.0.1 port={db} dbname=postgres", f"http://127.0.0.1:{s3}", "")
    with store._db() as cur:
        cur.execute("SELECT source FROM ltap_state WHERE id=1 AND version=2 AND epoch=1 AND head>0")
        row = cur.fetchone()
        if not row or digest(row[0].encode()) != data["registration"]:
            raise ValueError("wrong handoff registration")
        store.source = row[0]

    tenant, timeline = TenantId(data["tenant"]), TimelineId(data["timeline"])
    if json.loads(store.source)[2:4] != [str(tenant), str(timeline)]:
        raise ValueError("wrong handoff mapping")
    with TemporaryDirectory() as path, ExitStack() as resources:
        repo = Path(path)
        (repo / "config").write_text(
            f'[branch_name_mappings]\nmain = [["{tenant}", "{timeline}"]]\n'
        )
        endpoints = iter(nodes)
        config = Connections(
            f"host=127.0.0.1 port={pg} user=cloud_admin dbname=postgres connect_timeout=5",
            repo,
            Path(os.environ["NEON_BIN"]),
            tenant,
            f"http://127.0.0.1:{controller}",
            {node: (next(endpoints), next(endpoints)) for node in owners},
            [(node, next(endpoints), next(endpoints)) for node in members],
            "main",
            False,
        )
        scanner = scanner_path(config.neon_binpath)
        scanner_sha = digest(scanner.read_bytes())
        worker = config.attach(store.source, resources, Counter())
        previous = store.head()
        if not previous:
            raise ValueError("missing initial cut")
        worker.check(previous)
        with closing(Service(worker, store)) as peer:
            image = peer.refresh()
            if peer.epoch != 2 or previous.cut != image.parent or image.stats["wal_scans"] != 1:
                raise ValueError("wrong peer publication")
            pid = peer.process.pid
            arch = platform.machine()

    # Signal only after the publisher and its clients have shut down.
    with store._locked() as (cur, epoch, head):
        if (epoch, head) != (2, image.cut):
            raise ValueError("unexpected successor")
        cur.execute(
            "INSERT INTO ltap_receipt SELECT %s,%s,%s,cut,sha FROM ltap_images WHERE cut=%s",
            (arch, pid, scanner_sha, head),
        )
        if cur.rowcount != 1:
            raise ValueError("missing peer manifest")
    print(
        f"peer={arch} pid={pid} scanner={scanner_sha} epoch={epoch} parent={image.parent} cut={head} stats={image.stats}"
    )


if __name__ == "__main__":
    takeover(json.loads(Path(sys.argv[1]).read_text()))
