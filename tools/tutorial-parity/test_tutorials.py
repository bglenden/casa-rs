#!/usr/bin/env python3
# SPDX-License-Identifier: LGPL-3.0-or-later
"""Unit and smoke tests for the Jupytext tutorial scripts and parity harness."""

from __future__ import annotations

import ast
import os
import subprocess
import sys
import unittest
from pathlib import Path

import pytest

TOOLS_DIR = Path(__file__).resolve().parent
REPO_ROOT = TOOLS_DIR.parents[1]
sys.path.insert(0, str(TOOLS_DIR))

from fetch_casaguide import wikitext_to_jupytext  # noqa: E402
from run_tutorial_parity import check_all, load_registry  # noqa: E402


class WikitextConverterTests(unittest.TestCase):
    def test_converts_prose_headings_math_tables_and_python_blocks(self) -> None:
        sample = """
[[Category: Tests]]
== Introduction ==
Here is '''bold''' and ''italic'' prose with <tt>imhead</tt> and {{tclean_6.6.6}}.
See [https://casaguides.nrao.edu CASA Guides] and [[First Look at Imaging|imaging]].

* First item
* Second item

<math>\\alpha = 1.5</math>

{|
! ColA !! ColB
|-
| 1 || 2
|}

<source lang="bash">
ls -la
</source>

<source lang="python">
x = 1 + 2
</source>
"""
        out = wikitext_to_jupytext(
            sample,
            title="Sample Guide",
            page_url="https://casaguides.nrao.edu/index.php?title=Sample&oldid=123",
            oldid=123,
        )
        ast.parse(out)
        self.assertIn("formats: py:percent", out)
        self.assertIn("# SPDX-License-Identifier: LGPL-3.0-or-later", out)
        self.assertIn("oldid=123", out)
        self.assertIn("# ## Introduction", out)
        self.assertIn("**bold**", out)
        self.assertIn("*italic*", out)
        self.assertIn("`tclean`", out)
        self.assertIn("$\\alpha = 1.5$", out)
        self.assertIn("# | ColA | ColB |", out)
        self.assertIn("# ```bash", out)
        self.assertIn("# %%\nx = 1 + 2", out)

    def test_pre_with_equals_banner_does_not_become_heading(self) -> None:
        sample = "== Section ==\n<pre>\n=========\n</pre>\n"
        out = wikitext_to_jupytext(
            sample,
            title="Banner",
            page_url="https://casaguides.nrao.edu/index.php?oldid=1",
            oldid=1,
        )
        ast.parse(out)
        self.assertIn("# ```text\n# =========\n# ```", out)

    def test_strips_html_comments_and_converts_level1_heading(self) -> None:
        sample = "= Top Section =\nVisible text.\n<!--\n=== Hidden ===\n<source lang=\"python\">\nbad_code()\n</source>\n-->\n"
        out = wikitext_to_jupytext(
            sample,
            title="Comments",
            page_url="https://casaguides.nrao.edu/index.php?oldid=2",
            oldid=2,
        )
        ast.parse(out)
        self.assertIn("# ## Top Section", out)
        self.assertNotIn("bad_code()", out)
        self.assertNotIn("Hidden", out)


class RegistryAndTutorialStructureTests(unittest.TestCase):
    def test_registry_lists_all_30_runnable_tutorials(self) -> None:
        entries = load_registry()
        self.assertEqual(len(entries), 30)
        self.assertEqual(len({e["id"] for e in entries}), 30)

    def test_implemented_tutorials_pass_structural_checks(self) -> None:
        self.assertEqual(check_all(require_jupytext=False), 0)


def test_sim_alma_ppdisk_synthetic_smoke(tmp_path: Path) -> None:
    pytest.importorskip("casars")
    pytest.importorskip("matplotlib")
    fits = pytest.importorskip("astropy.io.fits")
    import numpy as np

    tutorial = REPO_ROOT / "tutorials" / "sim_alma_ppdisk.py"
    if not tutorial.is_file():
        pytest.skip("sim_alma_ppdisk.py not created yet")

    model = tmp_path / "ppdisk672_GHz_50pc.fits"
    header = fits.Header()
    header.update(
        CTYPE1="RA---SIN",
        CTYPE2="DEC--SIN",
        CTYPE3="STOKES",
        CTYPE4="FREQ",
        CUNIT1="deg",
        CUNIT2="deg",
        CUNIT4="Hz",
        CRPIX1=17.0,
        CRPIX2=17.0,
        CRPIX3=1.0,
        CRPIX4=1.0,
        CRVAL1=270.0001291667,
        CRVAL2=-22.9998888889,
        CRVAL3=1.0,
        CRVAL4=672e9,
        CDELT1=-0.02 / 3600,
        CDELT2=0.02 / 3600,
        CDELT3=1.0,
        CDELT4=8e9,
        RADESYS="FK5",
        EQUINOX=2000.0,
        SPECSYS="LSRK",
        BUNIT="Jy/pixel",
    )
    pixels = np.zeros((1, 1, 32, 32), dtype=np.float32)
    pixels[0, 0, 16, 16] = 0.1
    fits.writeto(model, pixels, header)

    config = tmp_path / "alma.out20.cfg"
    offsets = [(0, 0), (70, -15), (100, 35), (-10, 70), (50, 85), (40, 25), (-40, -45), (130, 105)]
    config.write_text(
        "# observatory=ALMA\n# coordsys=XYZ\n"
        + "".join(
            f"{2225021.1636 + dx} {-5440082.36994 + dy} -2481681.15054 12 A{i:02d}\n"
            for i, (dx, dy) in enumerate(offsets)
        ),
        encoding="utf-8",
    )

    env = os.environ.copy()
    env["CASA_RS_TUTORIAL_ENGINE"] = "native"
    env["CASA_RS_TUTORIAL_WORK_DIR"] = str(tmp_path)
    env["CASA_RS_TUTORIAL_ANTENNALIST"] = str(config)
    env["MPLBACKEND"] = "Agg"

    subprocess.run([sys.executable, str(tutorial)], cwd=tmp_path, env=env, check=True)
    for png in (
        "psim2.alma.out20.skymodel.png",
        "psim2.alma.out20.observe.png",
        "psim2.alma.out20.image.png",
        "psim2.alma.out20.analysis.png",
    ):
        path = tmp_path / "psim2" / png
        assert path.is_file() and path.read_bytes().startswith(b"\x89PNG\r\n\x1a\n")


if __name__ == "__main__":
    unittest.main()
