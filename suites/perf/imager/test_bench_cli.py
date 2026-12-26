"""The benchmark command must reach the normal application dataset boundary."""
import os
from pathlib import Path
import subprocess
import tempfile
import unittest


REPO = Path(__file__).resolve().parents[3]


@unittest.skipUnless((REPO / "target/release/casars-imager").is_file(),
                     "build the release casars-imager binary first")
class SpectralBenchmarkCliTests(unittest.TestCase):
    def preflight(self, gridder, **overrides):
        with tempfile.TemporaryDirectory() as root:
            environment = {key: value for key, value in os.environ.items()
                           if not key.startswith(("IMAGER_BENCH_", "BENCH_"))}
            environment.update({
                "IMAGER_BENCH_VALIDATE_RUST_CLI_ONLY": "1",
                "IMAGER_BENCH_SKIP_RUST": "1",
                "TMPDIR": root,
                "IMAGER_BENCH_GRIDDER": gridder,
                "IMAGER_BENCH_SPECMODE": "cube",
                "IMAGER_BENCH_CHANNEL_COUNT": "16",
                "IMAGER_BENCH_CUBE_START": "0",
                "IMAGER_BENCH_CUBE_WIDTH": "1",
                "IMAGER_BENCH_STANDARD_MFS_ACCELERATION": "cpu",
                **overrides,
            })
            return subprocess.run(
                [str(REPO / "scripts/bench-imager-vs-casa.sh"), str(Path(root) / "missing.ms")],
                env=environment, text=True, capture_output=True, timeout=30,
            )

    def test_t53_cube_families_reach_measurement_set_open(self):
        for gridder in ("standard", "wproject", "mosaic"):
            with self.subTest(gridder=gridder):
                result = self.preflight(gridder)
                self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
                self.assertIn("rust_cli_preflight=validated-before-measurement-set-open",
                              result.stdout)

    def test_copy_staging_needs_no_dataset_for_validation(self):
        result = self.preflight("mosaic", IMAGER_BENCH_SKIP_RUST="0", IMAGER_BENCH_PREBUILT="1",
                                IMAGER_BENCH_MS_STAGING="copy", IMAGER_BENCH_SAVEMODEL="modelcolumn")
        self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
        self.assertIn("rust_cli_preflight=validated-before-measurement-set-open", result.stdout)

    def test_invalid_channel_count_is_not_a_dataset_failure(self):
        result = self.preflight("standard", IMAGER_BENCH_CHANNEL_COUNT="invalid")
        self.assertNotEqual(result.returncode, 0)
        self.assertIn('parameter "channel_count"', result.stderr)
        self.assertNotIn("rust_cli_preflight=", result.stdout)


if __name__ == "__main__":
    unittest.main()
