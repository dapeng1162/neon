"""Measure the shared timeline between cells, outside the TP client window."""

from __future__ import annotations

import hashlib
import time
from typing import TYPE_CHECKING, Any

import psutil
from fixtures.common_types import Lsn
from fixtures.ltap_pagestream import connect
from fixtures.ltap_service import IMAGE_SETTINGS
from fixtures.neon_fixtures import tenant_get_shards

if TYPE_CHECKING:
    from fixtures.neon_fixtures import Endpoint
    from fixtures.pageserver.http import HistoricLayerInfo


def _covers(layer: HistoricLayerInfo, key: str) -> bool:
    low, high = layer.layer_file_name.split("__")[0].split("-")
    return low <= key < high


class History:
    """Observe CLOG segment zero in these fresh, small PG17 tenants."""

    def __init__(self, primary: Endpoint, *, images: bool):
        env = primary.env
        self.tenant = env.initial_tenant
        self.timeline = env.initial_timeline
        shards = tenant_get_shards(env, self.tenant)
        self.shard, self.server = next(pair for pair in shards if pair[0].shard_number == 0)
        self.images = images
        self.processes = []
        self.settings = {}
        for sid, server in shards:
            self.processes.append(
                psutil.Process(int((server.workdir / "pageserver.pid").read_text()))
            )
            with server.http_client() as http:
                effective = http.tenant_config(sid).effective_config
            settings = {k: effective[k] for k in IMAGE_SETTINGS}
            if images:
                assert settings == IMAGE_SETTINGS, settings
            self.settings[str(sid)] = settings
        assert len(self.processes) == 2
        self.first: tuple[int, int, bytes] | None = None
        self.covered = False
        self.previous = self._usage()

    def _usage(self) -> tuple[float, int]:
        cpu = 0.0
        writes = 0
        for proc in self.processes:
            times = proc.cpu_times()
            cpu += times.user + times.system
            writes += proc.io_counters().write_bytes
        return cpu, writes

    def before(self) -> None:
        with self.server.http_client() as http:
            self.layers = http.layer_map_info(self.shard, self.timeline).image_layers()

    def _read(self, cut: int, expires_us: int) -> bytes:
        with connect(self.server.service_port.pg, self.tenant, self.timeline, cut) as port:
            data = port.clog(0)
        assert time.time_ns() // 1000 < expires_us
        return data

    def record(self, cell: dict[str, Any]) -> None:
        cpu, writes = self._usage()
        cell["history"] = dict(
            settings=self.settings,
            cpu_seconds=cpu - self.previous[0],
            write_bytes=writes - self.previous[1],
            image_bytes=sum(layer.layer_file_size for layer in self.layers),
        )
        self.previous = cpu, writes
        for tick in cell["costs"]:
            # The sole segment read includes block zero regardless of which
            # page contains the latest transaction. See slru_block_to_key.
            assert 0 < tick["anchor"] < 32 * 32768 and tick["segments"] == 1
            cut = tick["cut"]
            if self.first is None:
                self.first = cut, tick["expires_us"], self._read(cut, tick["expires_us"])
                cell["history"]["first_clog_sha256"] = hashlib.sha256(self.first[2]).hexdigest()
            key = "01" + "00000000" + "00000001" + "00000000" + "00" + "00000000"
            available = [
                int(Lsn(layer.lsn_start))
                for layer in self.layers
                if _covers(layer, key) and self.first[0] < int(Lsn(layer.lsn_start)) <= cut
            ]
            if available:
                tick["clog_image_lsn"] = max(available)
                self.covered = True

    def check(self) -> None:
        assert self.first is not None
        cut, expires_us, data = self.first
        assert self._read(cut, expires_us) == data
        if self.images:
            assert self.covered, "no new CLOG image before a measured read"
