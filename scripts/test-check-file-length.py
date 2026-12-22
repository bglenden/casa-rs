#!/usr/bin/env python3
# SPDX-License-Identifier: LGPL-3.0-or-later
"""Verify check-file-length.py covers both Rust (.rs) and Metal (.metal) files."""

import runpy
import tempfile
import unittest
from pathlib import Path


checker = runpy.run_path(str(Path(__file__).with_name("check-file-length.py")))
LIMIT = checker["LIMIT"]
lengths = checker["lengths"]
find_problems = checker["find_problems"]


def write_lines(path: Path, count: int) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text("// line\n" * count, encoding="utf-8")


class FileLengthCheckTests(unittest.TestCase):
    def setUp(self):
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.root = Path(directory.name)

    def test_allows_rs_and_metal_at_limit(self):
        write_lines(self.root / "libs/demo/src/lib.rs", LIMIT)
        write_lines(self.root / "libs/demo/src/kernels/demo.metal", LIMIT)
        self.assertEqual(find_problems(self.root), [])

    def test_flags_oversized_rs_and_metal(self):
        write_lines(self.root / "libs/demo/src/big.rs", LIMIT + 1)
        write_lines(self.root / "libs/demo/src/kernels/big.metal", LIMIT + 2)
        problems = find_problems(self.root)
        self.assertEqual(
            problems,
            [
                f"libs/demo/src/big.rs: {LIMIT + 1} lines, over the {LIMIT}-line limit; split it",
                f"libs/demo/src/kernels/big.metal: {LIMIT + 2} lines, over the {LIMIT}-line limit; split it",
            ],
        )

    def test_ignores_target_directory(self):
        write_lines(self.root / "libs/demo/target/gen.rs", LIMIT + 10)
        write_lines(self.root / "libs/demo/target/gen.metal", LIMIT + 10)
        self.assertEqual(find_problems(self.root), [])

    def test_workspace_metal_sources_are_covered(self):
        metal_files = [
            (path, count) for path, count in lengths() if path.endswith(".metal")
        ]
        self.assertGreaterEqual(len(metal_files), 5)
        for path, count in metal_files:
            self.assertLessEqual(count, LIMIT, f"{path} exceeds {LIMIT} lines")


if __name__ == "__main__":
    unittest.main()
