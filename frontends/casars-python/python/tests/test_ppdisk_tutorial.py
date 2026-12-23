# SPDX-License-Identifier: LGPL-3.0-or-later
"""Native tutorial reproduction and negative controls for metadata comparison."""
import copy
import gzip
import json
import os
import subprocess
import unittest
from pathlib import Path
import sys

import numpy as np
import pytest

REPO_ROOT = Path(__file__).resolve().parents[4]
PARITY_TOOLS = REPO_ROOT / "tools" / "tutorial-parity"
SIMULATION_TOOLS = REPO_ROOT / "tools" / "simulation"
sys.path.insert(0, str(PARITY_TOOLS))
from compare_helpers import compare_coordinates, compare_utc_seconds  # noqa: E402

_CAPTURE_DRIVER = """
import gzip
import json
import os
import runpy
import shutil
import sys
from pathlib import Path

os.environ.setdefault("MPLBACKEND", "Agg")
sys.path.insert(0, sys.argv[1])
root = Path(sys.argv[2]).resolve()
tutorial = Path(sys.argv[3]).resolve()

from matplotlib.figure import Figure
from simobserve_graphics_oracle import artists
from casars.tasks import _runner

captured = {}
savefig = Figure.savefig


def capture(figure, filename, *args, **kwargs):
    name = Path(filename).name
    if name.startswith("."):  # native atomic PNG staging filename
        name = name[1:].rsplit(".", 2)[0]
    captured[name] = artists(figure)
    return savefig(figure, filename, *args, **kwargs)


Figure.savefig = capture

render = _runner._render_task_plots


def retain(plots, payload, workspace, plotms=None):
    name = "observe" if any("observe" in str(p["output_file"]) for p in plots) else "analyze"
    directory = root / "plots" / name
    directory.mkdir(parents=True, exist_ok=True)
    (directory / "plots.json").write_text(json.dumps(plots), encoding="utf-8")
    shutil.copy2(payload, directory / "arrays.bin")
    return render(plots, payload, workspace, plotms)


_runner._render_task_plots = retain
runpy.run_path(str(tutorial), run_name="__main__")
with gzip.open(root / "artists.json.gz", "wt", encoding="utf-8") as output:
    json.dump(captured, output, separators=(",", ":"))
"""


class CoordinateComparison(unittest.TestCase):
    def test_frequency_cannot_hide_angular_reference_or_increment_errors(self):
        expected = dict(reference=[2.1, -0.4, 1., 672e9],
                        increment=[-1e-8, 1e-8, 1., 32e9],
                        reference_pixel=[96., 96., 0., 0.],
                        frames=dict(direction=['J2000'], spectral=['LSRK']),
                        projection=dict(type='SIN', parameters=[0., 0.]))
        compare_coordinates(expected, expected)
        for field, axis, replacement in [('reference', 0, 2.2),
                                         ('increment', 0, -1.01e-8),
                                         ('reference_pixel', 0, 97.)]:
            actual = copy.deepcopy(expected)
            actual[field][axis] = replacement
            with self.subTest(field=field), self.assertRaises(AssertionError):
                compare_coordinates(actual, expected)
        actual = copy.deepcopy(expected)
        actual['frames']['spectral'] = ['TOPO']
        with self.assertRaises(AssertionError):
            compare_coordinates(actual, expected)


def test_time_comparison_allows_one_float64_step_in_utc_seconds():
    expected = np.array([4895221214.486427, 4895221224.486427])
    rounded = np.nextafter(expected, -np.inf)
    utc = dict(MEASINFO=dict(type="epoch", Ref="UTC"), QuantumUnits=["s"])
    assert compare_utc_seconds(rounded, expected, utc, utc) == np.spacing(expected[0])
    for invalid in (np.nextafter(rounded, -np.inf), expected - 35, expected + 86400):
        with pytest.raises(AssertionError):
            compare_utc_seconds(invalid, expected, utc, utc)
    tai = {**utc, "MEASINFO": {"type": "epoch", "Ref": "TAI"}}
    days = {**utc, "QuantumUnits": ["d"]}
    offset = dict(utc["MEASINFO"], RefOffMsr=dict(type="epoch", refer="UTC",
                                               m0=dict(value=1., unit="d")))
    shifted = {**utc, "MEASINFO": offset}
    for invalid_metadata in (tai, days, shifted):
        with pytest.raises(AssertionError):
            compare_utc_seconds(expected, expected, invalid_metadata, utc)


def test_native_tutorial_renders_and_retains_both_stages(tmp_path):
    pytest.importorskip("matplotlib")
    fits = pytest.importorskip("astropy.io.fits")
    output = tmp_path / "native"
    output.mkdir()
    model = output / "ppdisk672_GHz_50pc.fits"
    header = fits.Header()
    header.update(
        CTYPE1="RA---SIN", CTYPE2="DEC--SIN", CTYPE3="STOKES", CTYPE4="FREQ",
        CUNIT1="deg", CUNIT2="deg", CUNIT4="Hz",
        CRPIX1=17.0, CRPIX2=17.0, CRPIX3=1.0, CRPIX4=1.0,
        CRVAL1=270.0001291667, CRVAL2=-22.9998888889, CRVAL3=1.0, CRVAL4=672e9,
        CDELT1=-0.02 / 3600, CDELT2=0.02 / 3600, CDELT3=1.0, CDELT4=8e9,
        RADESYS="FK5", EQUINOX=2000.0, SPECSYS="LSRK", BUNIT="Jy/pixel",
    )
    pixels = np.zeros((1, 1, 32, 32), dtype=np.float32)
    pixels[0, 0, 16, 16] = 0.1
    pixels[0, 0, 12, 21] = 0.03
    fits.writeto(model, pixels, header)
    config = tmp_path / "alma.out20.cfg"
    offsets = [(0, 0), (70, -15), (100, 35), (-10, 70), (50, 85), (40, 25), (-40, -45), (130, 105)]
    config.write_text("# observatory=ALMA\n# coordsys=XYZ\n" + "".join(
        f"{2225021.1636 + dx} {-5440082.36994 + dy} -2481681.15054 12 A{index:02d}\n"
        for index, (dx, dy) in enumerate(offsets)
    ))
    env = os.environ.copy()
    env.update(
        CASA_RS_TUTORIAL_ENGINE="native",
        CASA_RS_TUTORIAL_WORK_DIR=str(output),
        CASA_RS_TUTORIAL_ANTENNALIST=str(config),
        CASA_RS_TUTORIAL_ALIGN_CASA_UTC="1",
        MPLBACKEND="Agg",
    )
    subprocess.run(
        [
            sys.executable,
            "-c",
            _CAPTURE_DRIVER,
            str(SIMULATION_TOOLS),
            str(output),
            str(REPO_ROOT / "tutorials" / "sim_alma_ppdisk.py"),
        ],
        check=True,
        cwd=output,
        env=env,
    )

    with gzip.open(output / "artists.json.gz", "rt") as records:
        artists = json.load(records)
    for stage in ("observe", "analyze"):
        retained = output / "plots" / stage
        assert (retained / "arrays.bin").stat().st_size > 0
        plots = json.loads((retained / "plots.json").read_text())
        assert plots
        for plot in plots:
            png = output / plot["output_file"]
            assert png.read_bytes().startswith(b"\x89PNG\r\n\x1a\n")
            assert artists[png.name]


if __name__ == '__main__':
    unittest.main()
