"""Build two disposable PG17 source trees for the V3 performance comparison.

Run with python3 -B bench_controls.py PATCHED_SOURCE NEW_OUTPUT. PATCHED_SOURCE
must be the out-of-tree postgres-src/v17 from prepare_postgres.py --series
series.csn. Configure, build and initdb each output independently.

B uses wide XIDs and native MVCC. C also records commit end LSNs in CSNLOG.
Both retain the patched layouts, shared-memory allocation and diagnostic
counters. They have no in-flight tracking or safe-prefix publication. Only
use them for local transactional benchmarks with fresh, disposable data.
AP reads, replication, recovery, DDL and Neon durability are outside this
comparison. D and E use the unmodified patched server with csn_visibility
set to legacy and csn respectively.
"""

import argparse
import os
import re
import shutil
import sys
import tempfile
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[3]))
from scripts.prepare_postgres import ROOT, STAMP, patch_set, tree_digest  # noqa: E402


def replace(path: Path, before: str, after: str = "", *, count: int = 1) -> None:
    """Fail closed when a patch moves a hook or changes its semantics."""
    text = path.read_text()
    if text.count(before) != count:
        raise ValueError(f"unexpected PG17 source in {path}, expected {count} × {before!r}")
    path.write_text(text.replace(before, after))


def remove_calls(path: Path, *calls: str) -> None:
    lines = path.read_text().splitlines(keepends=True)
    for call in calls:
        matches = [line for line in lines if line.strip() == call]
        if len(matches) != 1:
            raise ValueError(f"expected exactly one {call!r} in {path}")
        lines.remove(matches[0])
    path.write_text("".join(lines))


def transform(tree: Path, variant: str) -> None:
    src = tree / "src"
    backend = src / "backend"
    transam = backend / "access/transam"
    xlog = transam / "xlog.c"
    procarray = backend / "storage/ipc/procarray.c"
    guc = backend / "utils/misc/guc_tables.c"

    # Prevent either build from opening normal PGDATA or the other control.
    version = {"B": 17062, "C": 17063}[variant]
    replace(
        src / "include/catalog/pg_control.h",
        "#define PG_CONTROL_VERSION\t17052",
        f"#define PG_CONTROL_VERSION\t{version}",
    )
    replace(guc, '{"csn_read_safe", PGC_USERSET,', '{"csn_read_safe", PGC_INTERNAL,')
    remove_calls(
        guc, '{"verify", CSN_VISIBILITY_VERIFY, false},', '{"csn", CSN_VISIBILITY_CSN, false},'
    )
    replace(
        guc,
        "CSN_VISIBILITY_CSN, csn_visibility_options,",
        "CSN_VISIBILITY_LEGACY, csn_visibility_options,",
    )
    replace(
        backend / "access/heap/heapam_visibility.c",
        "csn_visibility = CSN_VISIBILITY_CSN;",
        "csn_visibility = CSN_VISIBILITY_LEGACY;",
    )

    # Remove the clock read as well as the slot update in WAL reservation.
    replace(
        xlog,
        "ReserveXLogInsertLocation(int size, TimestampTz started,",
        "ReserveXLogInsertLocation(int size,",
        count=2,
    )
    reservation = """
        {
            uint8 op = rechdr->xl_info & XLOG_XACT_OPMASK;
            bool commit = rechdr->xl_rmid == RM_XACT_ID &&
                (op == XLOG_XACT_COMMIT || op == XLOG_XACT_COMMIT_PREPARED);

            ReserveXLogInsertLocation(rechdr->xl_tot_len,
                                      commit ? GetCurrentTimestamp() : 0, &StartPos, &EndPos,
                                      &rechdr->xl_prev);
        }
    """
    pattern = r"\s+".join(map(re.escape, reservation.split()))
    matches = re.findall(pattern, xlog.read_text())
    if len(matches) != 1:
        raise ValueError("unexpected PG17 WAL reservation code")
    replace(
        xlog,
        matches[0],
        "ReserveXLogInsertLocation(rechdr->xl_tot_len, &StartPos, &EndPos, &rechdr->xl_prev);",
    )
    replace(
        xlog,
        "ReserveXLogInsertLocation(rechdr->xl_tot_len, 0,",
        "ReserveXLogInsertLocation(rechdr->xl_tot_len,",
    )
    replace(xlog, "\tif (started != 0)\n\t\tCsnReserve(endbytepos, started);\n")
    remove_calls(
        procarray,
        "CsnRetire(MyProcNumber, ProcGlobal->xids[myoff]);",
        "CsnRetire(GetNumberFromPGProc(proc), proc->xid);",
        "CsnSafe(NULL, &initial);",
    )
    replace(
        procarray,
        "CsnGetSnapshot(snapshot, &temp_xmin);",
        "snapshot->csnRead = snapshot->csnSafe = InvalidXLogRecPtr;\n\tsnapshot->csnHoleCount = 0;",
    )
    replace(procarray, "\tif (csn != InvalidXLogRecPtr)\n\t\tCsnReplay(csn);\n")
    remove_calls(transam / "xact.c", "CsnReplay(lsn);")
    remove_calls(backend / "postmaster/walwriter.c", "CsnPublishDurable();")
    # An untracked prefix never advances. No AP snapshots can exist here.
    remove_calls(
        backend / "commands/tablecmds.c",
        "WaitForCsnPrefix(XactLastCommitEnd, WAIT_EVENT_CSN_PARTITION_VISIBILITY);",
        "WaitForCsnPrefix(CsnLookup(marker), WAIT_EVENT_CSN_PARTITION_VISIBILITY);",
    )
    remove_calls(
        backend / "commands/indexcmds.c",
        "WaitForCsnPrefix(limits.csnRead, WAIT_EVENT_CSN_INDEX_VISIBILITY);",
    )

    if variant == "B":
        # Include the bootstrap, PREPARE / COMMIT PREPARED and redo paths.
        remove_calls(xlog, "CsnZeroPage(0, false);", "CsnCheckpoint();")
        remove_calls(transam / "varsup.c", "CsnExtend(full_xid);")
        remove_calls(
            transam / "xact.c",
            "CsnCommitTree(xid, nchildren, children, XactLastRecEnd);",
            "CsnCommitTree(xid, parsed->nsubxacts, parsed->subxacts, lsn);",
        )
        remove_calls(transam / "twophase.c", "CsnCommitTree(xid, nchildren, children, recptr);")
        remove_calls(
            transam / "clog.c", "CsnTruncate(oldestXact);", "CsnTruncate(xlrec.oldestXact);"
        )
        replace(
            transam / "clog.c",
            "CsnZeroPage(page, false);",
            'elog(PANIC, "unexpected CSNLOG WAL in benchmark B");',
        )
        remove_calls(
            src / "bin/pg_resetwal/pg_resetwal.c",
            'EnsureXidPage("pg_csnlog", value, BLCKSZ / sizeof(XLogRecPtr));',
        )
        replace(
            backend / "utils/adt/xid8funcs.c", "end = CsnLookup(xid);", "end = InvalidXLogRecPtr;"
        )

    (tree / ".neon-bench-control").write_text(
        f"Disposable benchmark {variant}, PG_CONTROL_VERSION {version}\n"
    )


def generate(source: Path, output: Path) -> None:
    source = source.resolve(strict=True)
    if os.path.lexists(output):
        raise ValueError(f"output already exists: {output}")
    output = output.parent.resolve(strict=True) / output.name
    if (
        "vendor" in source.parts
        or output.is_relative_to(ROOT)
        or output.is_relative_to(source)
        or source.is_relative_to(output)
        or "vendor" in output.parts
        or ".git" in output.parts
    ):
        raise ValueError("use an independent output outside the source, vendor and Neon trees")

    stamp = source / STAMP
    if not stamp.is_file() or stamp.is_symlink() or (source / ".git").exists():
        raise ValueError("expected a prepared PG17 out-of-tree source")
    key, digest = stamp.read_text().split()
    if key != patch_set("series.csn")[1]:
        raise ValueError("expected the current series.csn stamp, rebuild the prepared PG17 source")

    # Copy first and validate the copy, before editing any files. A symlink
    # in the input must never turn a generated edit into a source-tree edit.
    with tempfile.TemporaryDirectory(dir=output.parent) as tmp:
        b = Path(tmp) / "B"
        c = Path(tmp) / "C"
        shutil.copytree(source, b, symlinks=True, ignore=shutil.ignore_patterns(".git", STAMP))
        if tree_digest(b) != digest:
            raise ValueError("the prepared PG17 tree changed since patch replay")
        shutil.copytree(b, c)
        transform(b, "B")
        transform(c, "C")
        output.mkdir()
        b.rename(output / "B")
        c.rename(output / "C")
    print(f"Created disposable benchmark sources {output / 'B'} and {output / 'C'}")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("source", type=Path)
    parser.add_argument("output", type=Path)
    args = parser.parse_args()
    try:
        generate(args.source, args.output)
    except (ValueError, OSError) as exc:
        parser.exit(1, f"Could not generate benchmark controls: {exc}\n")
