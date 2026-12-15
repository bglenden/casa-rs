# SPDX-License-Identifier: LGPL-3.0-or-later
"""Commands for opt-in continuum diagnostics in casa-imaging's api test."""

from pathlib import Path


def continuum_test_command(binary: Path, test: str) -> list[str]:
    """Select the fully qualified test so libtest cannot skip the outer module."""
    return [
        str(binary),
        f"continuum_application::{test}",
        "--exact",
        "--ignored",
        "--nocapture",
        "--test-threads=1",
    ]
