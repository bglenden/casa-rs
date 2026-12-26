# SPDX-License-Identifier: LGPL-3.0-or-later
"""A valid tutorial script can still produce a broken notebook."""

from pathlib import Path

import pytest
from run_tutorial_parity import REPO_ROOT, validate_tutorial_file


@pytest.mark.parametrize(
    ("fragment", "diagnostic"),
    [
        ("# %%\nvalue = (\n# %%\n42)", "syntax error in notebook cell"),
        ("# %% [markdown]\nvalue = 42", "changed executable Python"),
    ],
)
def test_notebook_must_preserve_executable_cells(tmp_path: Path, fragment: str, diagnostic: str) -> None:
    pytest.importorskip("jupytext")
    guide = REPO_ROOT / "tutorials" / "sim_alma_ppdisk.py"
    sample = tmp_path / "sample.py"
    sample.write_text(guide.read_text(encoding="utf-8") + "\n" + fragment + "\n", encoding="utf-8")
    errors = validate_tutorial_file(sample, {}, require_jupytext=True)
    assert len(errors) == 1 and diagnostic in errors[0], errors
