"""Run with python3 -m unittest scripts.test_prepare_postgres (no submodules needed)."""

import json
import shutil
import subprocess
import tempfile
import unittest
from pathlib import Path

from scripts.prepare_postgres import ROOT, STAMP, tree_digest


def patch(file: str, before: str, after: str) -> str:
    return f"--- a/{file}\n+++ b/{file}\n@@ -1 +1 @@\n-{before}\n+{after}\n"


class PreparePostgres(unittest.TestCase):
    def setUp(self) -> None:
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.root = Path(tmp.name)
        self.build = self.root / "out"
        self.src = self.root / "vendor/postgres-v17"
        self.patches = self.root / "pg_patches/v17"
        self.dst = self.build / "postgres-src/v17"
        self.src.mkdir(parents=True)
        self.patches.mkdir(parents=True)
        (self.root / "scripts").mkdir()
        for file in ("Makefile", "postgres.mk", "scripts/prepare_postgres.py"):
            shutil.copy(ROOT / file, self.root / file)
        configure = self.src / "configure"
        configure.write_text('#!/bin/sh\necho "$@" > config.status\n')
        configure.chmod(0o755)
        (self.src / "a").write_text("one\n")
        (self.src / "b").write_text("two\n")
        sha = "a" * 40
        (self.src.parent / "revisions.json").write_text(json.dumps({"v17": ["17.5", sha]}))
        (self.patches / "BASE_REVISION").write_text(f"{sha}\n{tree_digest(self.src)}\n")
        (self.patches / "series").write_text("# comment\n\n1.patch\n2.patch\n")
        (self.patches / "1.patch").write_text(patch("a", "one", "new"))
        (self.patches / "2.patch").write_text(patch("b", "two", "other"))

    def make(self, target: str = "postgres-prepare-v17", *options: str, fail: bool = False) -> None:
        result = subprocess.run(
            ["make", "-s", f"BUILD_DIR={self.build}", target, *options],
            cwd=self.root,
            capture_output=True,
            text=True,
        )
        self.assertEqual(result.returncode != 0, fail, result.stdout + result.stderr)

    def test_csn_build_ignores_standard_install_cache(self) -> None:
        # Inspect the recursive make invocation without building Rust or PostgreSQL.
        args = subprocess.check_output(
            [
                "make",
                "-s",
                "neon-csn",
                f"BUILD_DIR={self.build}",
                "PG_INSTALL_CACHED=1",
                "PG_V17_BASELINE=1",
                "MAKE=echo",
            ],
            cwd=self.root,
            text=True,
        ).split()
        self.assertIn("PG_INSTALL_CACHED=", args)
        self.assertIn("PG_V17_BASELINE=", args)
        self.assertIn(f"BUILD_DIR={self.build}/csn", args)
        self.assertIn(f"CARGO_TARGET_DIR={self.build}/csn/target", args)
        self.assertIn(f"WALPROPOSER_LIB_DIR={self.build}/csn/walproposer-lib", args)
        self.assertIn("PG_V17_SERIES=series.csn", args)

    def test_cache_and_configuration_follow_content_and_order(self) -> None:
        self.make("postgres-configure-v17")
        status = self.build / "v17/config.status"
        version = status.read_text()
        stamp = self.dst / STAMP
        key = stamp.read_text()
        self.assertEqual((self.dst / "a").read_text(), "new\n")
        self.assertEqual((self.src / "a").read_text(), "one\n")
        mtime = status.stat().st_mtime_ns
        self.make("postgres-configure-v17")
        self.assertEqual(mtime, status.stat().st_mtime_ns)
        (self.patches / "series").write_text("2.patch\n1.patch\n")
        self.make("postgres-configure-v17")
        self.assertNotEqual(key, stamp.read_text())
        self.assertNotEqual(version, status.read_text())
        (self.patches / "1.patch").write_text(patch("a", "one", "changed"))
        self.make()
        self.assertEqual((self.dst / "a").read_text(), "changed\n")
        (self.dst / "b").write_text("stale\n")
        self.make()
        self.assertEqual((self.dst / "b").read_text(), "other\n")

    def test_failed_replay_preserves_previous_build_and_source(self) -> None:
        self.make()
        key = (self.dst / STAMP).read_text()
        (self.patches / "1.patch").write_text(patch("a", "one", "changed"))
        (self.patches / "2.patch").write_text(patch("b", "bad context", "other"))
        self.make("postgres-check-patches-v17", fail=True)
        self.make(fail=True)
        self.assertEqual((self.dst / STAMP).read_text(), key)
        self.assertEqual((self.dst / "a").read_text(), "new\n")
        self.assertEqual((self.src / "a").read_text(), "one\n")
        self.assertEqual((self.src / "b").read_text(), "two\n")

    def test_verify_even_on_cache_hits_without_git(self) -> None:
        self.make()
        (self.src / "a").write_text("altered\n")
        self.make(fail=True)
        (self.src / "a").write_text("one\n")
        (self.src / "configure").chmod(0o644)
        self.make(fail=True)
        (self.src / "configure").chmod(0o755)
        (self.src.parent / "revisions.json").write_text(json.dumps({"v17": ["17.5", "b" * 40]}))
        self.make(fail=True)

    def test_build_must_not_replace_or_write_into_the_source(self) -> None:
        self.make("postgres-prepare-v17", f"BUILD_DIR={self.src}/out", fail=True)
        self.assertFalse((self.src / "out").exists())
        for directory in ("postgres-src/v17", "v17", "pgxn-v17", "walproposer-lib"):
            with self.subTest(directory=directory):
                output = self.build / directory
                source = output / "archive"
                shutil.copytree(self.src, source)
                self.make("postgres-prepare-v17", f"PG_V17_SOURCE={source}", fail=True)
                self.assertEqual(tree_digest(source), tree_digest(self.src))
                output.rename(output.with_suffix(".saved"))
                output.symlink_to(self.src)
                self.make(fail=True)
                output.unlink()

    def test_only_explicit_series_and_baseline(self) -> None:
        (self.patches / "series.csn").write_text("2.patch\n")
        self.make("postgres-prepare-v17", "PG_V17_SERIES=series.csn")
        self.assertEqual((self.dst / "a").read_text(), "one\n")
        self.assertEqual((self.dst / "b").read_text(), "other\n")
        self.make("postgres-prepare-v17", "PG_V17_BASELINE=1")
        self.assertEqual((self.dst / "b").read_text(), "two\n")
        self.make("postgres-prepare-v17", "PG_V17_SERIES=../series", fail=True)
        for invalid in ("1.patch\n1.patch\n", "../1.patch\n", "missing.patch\n"):
            (self.patches / "series").write_text(invalid)
            self.make(fail=True)
