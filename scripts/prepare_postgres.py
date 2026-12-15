"""Verify the pinned PG17 sources and replay Neon's patch series out of tree."""

import argparse
import fcntl
import hashlib
import json
import os
import re
import shutil
import subprocess
import tempfile
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
SOURCE = ROOT / "vendor/postgres-v17"
PATCHES = ROOT / "pg_patches/v17"
STAMP = ".neon-patch-id"


def tree_digest(root: Path) -> str:
    """Hash file names, executable bits and contents, including in Docker without .git."""
    digest = hashlib.sha256()
    for directory, subdirs, files in os.walk(root):
        subdirs[:] = sorted(name for name in subdirs if name != ".git")
        for name in sorted(files + subdirs):
            path = Path(directory) / name
            if path.is_symlink():
                raise ValueError(f"unexpected symlink in PostgreSQL source: {path}")
            if path.is_dir() or path in (root / ".git", root / STAMP):
                continue
            digest.update(path.relative_to(root).as_posix().encode() + b"\0")
            digest.update(b"x" if path.stat().st_mode & 0o111 else b"-")
            digest.update(hashlib.sha256(path.read_bytes()).digest())
    return digest.hexdigest()


def verify_base(source: Path) -> str:
    revision, digest = (PATCHES / "BASE_REVISION").read_text().split()
    if json.loads((ROOT / "vendor/revisions.json").read_text())["v17"] != ["17.5", revision]:
        raise ValueError("BASE_REVISION does not match vendor/revisions.json for PostgreSQL 17.5")
    if not (source / "configure").is_file():
        raise ValueError("initialize vendor/postgres-v17 with git submodule update --init")
    for repo, ref in ((ROOT, "HEAD:vendor/postgres-v17"), (source, "HEAD")):
        if (repo / ".git").exists():
            sha = subprocess.check_output(["git", "rev-parse", ref], cwd=repo, text=True)
            if sha.strip() != revision:
                raise ValueError(f"{repo} {ref} does not match BASE_REVISION {revision}")
    if tree_digest(source) != digest:
        raise ValueError(f"{source} is not a clean copy of {revision}")
    return digest


def read_series(series: str) -> dict[str, bytes]:
    patches = {}
    for line in (PATCHES / series).read_text().splitlines():
        name = line.partition("#")[0].strip()
        if not name:
            continue
        if not re.fullmatch(r"[\w-][\w.-]*\.patch", name) or name in patches:
            raise ValueError(f"invalid or duplicate patch name: {name!r}")
        patches[name] = (PATCHES / name).read_bytes()
    return patches


def patch_set(series: str, baseline: bool = False) -> tuple[dict[str, bytes], str]:
    """Return the exact patch bytes and the source stamp used to replay them."""
    patches = {} if baseline else read_series(series)
    digest = hashlib.sha256((PATCHES / "BASE_REVISION").read_bytes())
    digest.update(b"baseline" if baseline else series.encode())
    for name, data in patches.items():
        digest.update(name.encode() + b"\0" + hashlib.sha256(data).digest())
    return patches, digest.hexdigest()


def prepare(build_dir: Path, source: Path, series: str, baseline: bool, check: bool) -> None:
    dest = build_dir.resolve() / "postgres-src/v17"
    # Replaying replaces the source copy. Reconfiguring also discards these
    # object trees in postgres.mk. Never let either operation touch the input.
    for directory in ("postgres-src/v17", "v17", "pgxn-v17", "walproposer-lib"):
        output = (build_dir / directory).resolve()
        for original in {source.resolve(), SOURCE.resolve()}:
            if output.is_relative_to(original) or original.is_relative_to(output):
                raise ValueError(f"build path {output} overlaps PostgreSQL source {original}")
    base = verify_base(source)
    patches, key = patch_set(series, baseline)
    dest.parent.mkdir(parents=True, exist_ok=True)
    with (dest.parent / ".v17.lock").open("a") as lock:
        fcntl.flock(lock, fcntl.LOCK_EX)
        if dest.exists() and not check:
            old_key, old_tree = (dest / STAMP).read_text().split()
            if old_key == key and tree_digest(dest) == old_tree:
                return
        with tempfile.TemporaryDirectory(dir=dest.parent) as tmp:
            stage = Path(tmp) / "src"
            shutil.copytree(source, stage, ignore=shutil.ignore_patterns(".git"), symlinks=True)
            if tree_digest(stage) != base:
                raise ValueError("PostgreSQL sources changed during preparation")
            for name, data in patches.items():
                print(f"Applying {name}", flush=True)
                subprocess.run(
                    ["git", "apply", "--no-index", "--whitespace=nowarn", "-"],
                    input=data,
                    cwd=stage,
                    check=True,
                )
            if check:
                return
            (stage / STAMP).write_text(f"{key}\n{tree_digest(stage)}\n")
            if dest.exists():
                dest.rename(Path(tmp) / "previous")
            stage.rename(dest)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("build_dir", type=Path)
    parser.add_argument("--source", type=Path, default=SOURCE)
    parser.add_argument("--series", choices=("series", "series.csn"), default="series")
    parser.add_argument("--baseline", action="store_true", help="prepare the unpatched sources")
    parser.add_argument("--check", action="store_true", help="replay without updating the build")
    args = parser.parse_args()
    try:
        prepare(args.build_dir, args.source, args.series, args.baseline, args.check)
    except (ValueError, OSError, subprocess.CalledProcessError) as error:
        parser.exit(1, f"could not prepare PostgreSQL 17: {error}\n")
