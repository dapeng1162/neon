"""Exercise the paired comparison without timing anything on CI hosts."""

import json
import tempfile
import unittest
from pathlib import Path

from ltap_prototypes import HIGHER, LOWER, MODES, PAIRED_BLOCKS, summarize


class PairedCampaign(unittest.TestCase):
    def test_controls(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            for number, block in enumerate(PAIRED_BLOCKS, 1):
                for key in block:
                    folder = root / f"{key}{number}"
                    result = folder / "ltap-test/test_ltap_mix"
                    result.mkdir(parents=True)
                    plugin = "old" if key == "O" else "new"
                    build = {
                        "prefix": plugin,
                        "postgres": "pg",
                        "libduckdb.so": "lib",
                        "pg_duckdb.so": plugin,
                    }
                    (folder / "installation.json").write_text(json.dumps(build))
                    metrics = dict.fromkeys(HIGHER | LOWER, 100)
                    (result / "tp.json").write_text(json.dumps({"metrics": metrics}))
                    if MODES[key] == "pure":
                        continue
                    (result / "txn.0").write_text("0 0 0 0 0 1\n0 1 0 0 0 4\n")
                    elapsed = 100 if key in "DO" else 200
                    samples = [
                        dict(phase=phase, start_us=2, end_us=3, elapsed_ns=elapsed)
                        for phase in ("cold", "warm", "refill", "mixed")
                    ]
                    mix = dict(mode=MODES[key], overlap=1, replay_ns=1, samples=samples)
                    (result / "mix.json").write_text(json.dumps(mix))
            summarize(root, paired=True)

            # D still beats both native modes. Only the O control catches this.
            for number in range(1, 5):
                path = root / f"D{number}/ltap-test/test_ltap_mix/mix.json"
                report = json.loads(path.read_text())
                report["samples"][-1]["elapsed_ns"] = 121
                path.write_text(json.dumps(report))
            with self.assertRaisesRegex(SystemExit, "mixed D vs O degraded"):
                summarize(root, paired=True)
            with self.assertRaisesRegex(SystemExit, "mixed D vs O degraded"):
                summarize(root)

            # A stale environment must not silently compare a build to itself.
            for number in range(1, 5):
                (root / f"O{number}/installation.json").write_bytes(
                    (root / f"D{number}/installation.json").read_bytes()
                )
            with self.assertRaisesRegex(ValueError, "two distinct"):
                summarize(root, paired=True)


if __name__ == "__main__":
    unittest.main()
