"""Retain a native Neon backup minus the registered, single-segment heap main forks."""

from __future__ import annotations

import hashlib
import io
import json
import tarfile
from pathlib import Path
from tempfile import TemporaryDirectory
from typing import TYPE_CHECKING

from fixtures.common_types import Lsn
from fixtures.ltap_codec import BLOCK, decode
from fixtures.ltap_service import digest

if TYPE_CHECKING:
    from fixtures.ltap_direct import Direct, Image
    from fixtures.neon_fixtures import PgBin


def _sha(path: Path) -> str:
    with path.open("rb") as data:
        return hashlib.file_digest(data, "sha256").hexdigest()


def _copy(
    source: tarfile.TarFile, target: tarfile.TarFile, paths: set[str], *, strip: bool
) -> dict[str, str]:
    hashes = {}
    for member in source:
        name = member.name.removeprefix("./")
        if name.rpartition(".")[0] in paths and name.rpartition(".")[2].isdigit():
            raise ValueError("multi-segment heap")
        if name in paths:
            if not strip or name in hashes or not member.isfile():
                raise ValueError("duplicate or invalid heap")
            data = source.extractfile(member)
            if data is None:
                raise ValueError("missing file data")
            hashes[name] = digest(data.read())
        else:
            target.addfile(member, source.extractfile(member) if member.isfile() else None)
    return hashes


def retain(pg: PgBin, worker: Direct, image: Image, directory: Path) -> None:
    if not worker.unsharded:
        raise ValueError("fullbackup requires one owner")
    worker.check(image)
    with TemporaryDirectory(dir=directory, prefix=".ltap-") as tmp:
        stage = Path(tmp)
        _retain(pg, worker, image, stage)
        # Same filesystem, no replacement. Inventory is the completion marker.
        remainder = directory / "remainder.tar"
        remainder.hardlink_to(stage / remainder.name)
        try:
            (directory / "inventory.json").hardlink_to(stage / "inventory.json")
        except BaseException:
            remainder.unlink()
            raise


def _retain(pg: PgBin, worker: Direct, image: Image, directory: Path) -> None:
    native = directory / "native.tar"
    remainder = directory / "remainder.tar"
    prev = image.stats.get("prev_lsn", 0)
    if not (image.parent or worker.start) <= prev < image.cut or prev % 8:
        raise ValueError("missing WAL predecessor")
    # A historical fullbackup cannot infer the predecessor from the tip.
    pg.run_capture(
        [
            "psql",
            "--no-psqlrc",
            worker.env.pageserver.connstr(),
            "-c",
            f"fullbackup {worker.env.initial_tenant} {worker.timeline} {Lsn(image.cut)} {Lsn(prev)}",
            "-o",
            str(native),
        ]
    )
    paths = {f"base/{worker.database}/{rel}": leaf for leaf, rel in worker.leaves.items()}
    with tarfile.open(native) as src, tarfile.open(remainder, "x") as dst:
        for name in ("neon.signal", "zenith.signal"):
            files = [member for member in src if member.name.removeprefix("./") == name]
            if len(files) != 1 or not files[0].isfile():
                raise ValueError("missing or duplicate WAL signal")
            signal = src.extractfile(files[0])
            if signal is None or signal.read() != f"PREV LSN: {Lsn(prev)}".encode():
                raise ValueError("wrong WAL predecessor")
        hashes = _copy(src, dst, set(paths), strip=True)
    if hashes.keys() != paths.keys():
        raise ValueError("incomplete native backup")
    descriptor = [1, image.source, image.cut, image.sizes, paths, hashes, _sha(remainder)]
    (directory / "inventory.json").write_text(json.dumps(descriptor))
    native.unlink()


def reconstruct(directory: Path, image: Image, output: Path) -> None:
    version, source, cut, sizes, paths, hashes, remainder_sha = json.loads(
        (directory / "inventory.json").read_text()
    )
    remainder = directory / "remainder.tar"
    if (version, source, cut, sizes) != (1, image.source, image.cut, image.sizes) or _sha(
        remainder
    ) != remainder_sha:
        raise ValueError("wrong backup identity")
    expected = {
        f"base/{r[1]}/{r[3]}": f"{r[0]}/{r[3]}" for r in json.loads(source)[4] if r[4] == "r"
    }
    if (
        paths != expected
        or len(paths) != 4
        or set(paths.values()) != sizes.keys()
        or hashes.keys() != paths.keys()
    ):
        raise ValueError("wrong heap inventory")
    if {k for k in image.groups if k.endswith(".parquet")} != {
        f"{leaf}/{b}.parquet" for leaf, size in sizes.items() for b in range(size)
    }:
        raise ValueError("wrong block inventory")
    heaps = {}
    for name, leaf in paths.items():
        heap = b"".join(
            decode(image.groups[f"{leaf}/{b}.parquet"], f"{source}/{leaf}", b)
            for b in range(sizes[leaf])
        )
        if len(heap) != sizes[leaf] * BLOCK or digest(heap) != hashes[name]:
            raise ValueError("heap digest mismatch")
        heaps[name] = heap
    with TemporaryDirectory(dir=output.parent, prefix=".ltap-") as tmp:
        staged = Path(tmp) / "rebuilt.tar"
        with tarfile.open(remainder) as src, tarfile.open(staged, "x") as dst:
            _copy(src, dst, set(paths), strip=False)
            for name, heap in heaps.items():
                member = tarfile.TarInfo(name)
                member.mode = 0o600
                member.size = len(heap)
                dst.addfile(member, io.BytesIO(heap))
        output.hardlink_to(staged)
