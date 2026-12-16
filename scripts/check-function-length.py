#!/usr/bin/env python3
# SPDX-License-Identifier: LGPL-3.0-or-later
"""Keep the workspace free of clippy::too_many_lines suppressions.

`clippy::too_many_lines` is denied workspace-wide with the threshold in
`clippy.toml`. A function must be split rather than carrying an `#[expect]`
or `#[allow]` for the lint. This guard runs in `just arch-check`.
"""

import pathlib
import re
import sys

ROOT = pathlib.Path(__file__).resolve().parent.parent
SCAN_ROOTS = ("libs", "surfaces", "frontends", "dev", "suites")
SUPPRESSION = re.compile(
    r"(?s)#\s*!?\s*\[\s*(?:expect|allow)\s*\((?:[^\[\]]|\[[^\]]*\])*?too_many_lines"
)


def rust_files():
    for root_name in SCAN_ROOTS:
        scan_root = ROOT / root_name
        if not scan_root.exists():
            continue
        for path in sorted(scan_root.rglob("*.rs")):
            if "target" in path.relative_to(ROOT).parts:
                continue
            yield path


def main():
    problems = []
    for path in rust_files():
        text = path.read_text(encoding="utf-8")
        for match in SUPPRESSION.finditer(text):
            line = text.count("\n", 0, match.start()) + 1
            problems.append(f"{path.relative_to(ROOT).as_posix()}:{line}")
    for problem in problems:
        print(
            f"check-function-length: {problem}: remove the too_many_lines suppression and split the function",
            file=sys.stderr,
        )
    return 1 if problems else 0


if __name__ == "__main__":
    sys.exit(main())
