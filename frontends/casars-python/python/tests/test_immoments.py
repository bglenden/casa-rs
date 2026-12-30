# SPDX-License-Identifier: LGPL-3.0-or-later
"""CASA task parameters and live readback for immoments products."""

import json
import os
from pathlib import Path
import shutil
import subprocess

import numpy as np
import pytest

from casars import tasks, tools


ROOT = Path(__file__).resolve().parents[4]
DATA = ROOT / "libs/casacore/casa-images/tests/data/immoments"
CASA_PYTHON = Path(os.environ.get("CASA_RS_CASA_PYTHON", "/Applications/CASA.app/Contents/MacOS/python3"))
ORACLE = ROOT / "tools/casa-compat"
REFERENCE = json.loads((DATA / "expected.json").read_text())
assert REFERENCE["casa_version"] == "6.7.6.14"
CASES = REFERENCE["cases"]


@pytest.fixture
def workspace(tmp_path, monkeypatch):
    shutil.copytree(DATA, tmp_path, dirs_exist_ok=True, ignore=shutil.ignore_patterns("table.lock"))
    monkeypatch.chdir(tmp_path)
    return tmp_path


def run(name, product):
    case = CASES[name]
    return tasks.immoments(case["imagename"], outfile=product, **case["params"])


def test_immoments_products_and_defaults(workspace):
    assert run("subset", "selected.out") is None
    selected = tools.image()
    assert selected.open("selected.out")
    assert selected.shape().tolist() == [2, 2, 1, 1]
    assert selected.coordsys().stokes() == ["Q"]
    selected.done()

    assert run("all_positive", "all.out") is None
    products = CASES["all_positive"]["products"]
    assert {path.name for path in workspace.glob("all.out*")} == {
        "all.out" + suffix for suffix in products
    }

    with pytest.raises(RuntimeError, match="mask should not be extended"):
        run("stretch_off", "refused.out")
    with pytest.raises(RuntimeError, match="median coordinate"):
        run("median_needs_range", "refused.out")
    assert not (workspace / "refused.out").exists()


@pytest.mark.parametrize(("keyword", "limits", "expected"), [
    ("includepix", [0.03, 0.07], [False, True, True, True, True, False]),
    ("excludepix", [0.07, 0.13], [True, True, False, False, True, True]),
])
def test_float32_cutoff_boundaries(tmp_path, keyword, limits, expected):
    lower, upper = np.asarray(limits, dtype=np.float32)
    samples = [
        np.nextafter(lower, np.float32(-np.inf)), lower,
        np.nextafter(lower, np.float32(np.inf)),
        np.nextafter(upper, np.float32(-np.inf)), upper,
        np.nextafter(upper, np.float32(np.inf)),
    ]
    pixels = np.zeros((len(samples), 2, 1, 2), dtype=np.float32)
    pixels[:, 0, 0, 0] = samples
    mask = np.zeros_like(pixels, dtype=bool)
    mask[:, 0, 0, 0] = True
    source = str(tmp_path / "cutoffs.image")
    output = str(tmp_path / "native.image")
    image = tools.image()
    assert image.fromarray(source, pixels)
    assert image.putregion(pixelmask=mask)
    image.done()
    options = {keyword: limits}
    tasks.immoments(source, outfile=output, chans="0~1", **options)
    assert image.open(output)
    values = image.getchunk()
    valid = image.getchunk(getmask=True)
    image.done()
    np.testing.assert_array_equal(valid[:, 0, 0, 0], expected)
    assert not valid[:, 1].any()

    assert image.open(source)
    product = image.moments(drop=False, **options)
    np.testing.assert_array_equal(product.getchunk(getmask=True), valid)
    np.testing.assert_allclose(product.getchunk()[valid], values[valid], rtol=1e-6)
    product.done()
    image.done()

    if CASA_PYTHON.is_file():
        oracle = str(tmp_path / "casa.image")
        probe = """
import json
import sys
from casatasks import immoments, version_string
assert version_string() == "6.7.6.14"
immoments(sys.argv[1], outfile=sys.argv[2], chans="0~1", **json.loads(sys.argv[3]))
"""
        proc = subprocess.run(
            [str(CASA_PYTHON), "-I", "-c", probe, source, oracle, json.dumps(options)],
            cwd=tmp_path,
            capture_output=True,
            text=True,
            timeout=120,
        )
        assert proc.returncode == 0, proc.stdout + proc.stderr
        assert image.open(oracle)
        np.testing.assert_array_equal(image.getchunk(getmask=True), valid)
        np.testing.assert_allclose(image.getchunk()[valid], values[valid], rtol=1e-6)
        image.done()


def test_float64_cutoff_keeps_double_precision(tmp_path):
    source = str(tmp_path / "double.image")
    output = str(tmp_path / "moment.image")
    pixels = np.array([[np.float32(0.03), 0.0], [0.03, 0.0]], dtype=np.float64)
    image = tools.image()
    assert image.fromarray(source, pixels[:, None, None, :], type="d")
    image.done()
    tasks.immoments(source, outfile=output, includepix=[0.03, 1.0])
    assert image.open(output)
    np.testing.assert_array_equal(image.getchunk(getmask=True)[:, 0, 0, 0], [False, True])
    image.done()


def assert_beams(actual, reference):
    if isinstance(reference, dict) and "unit" in reference:
        radians = {"rad": 1.0, "deg": np.pi / 180, "arcmin": np.pi / 10800, "arcsec": np.pi / 648000}
        assert actual["value"] * radians[actual["unit"]] == pytest.approx(
            reference["value"] * radians[reference["unit"]], rel=1e-6, abs=1e-12)
    elif isinstance(reference, dict):
        assert actual.keys() == reference.keys()
        for key, value in reference.items():
            assert_beams(actual[key], value)
    else:
        assert actual == reference


def test_casa_reopens_immoments_products(workspace):
    if not CASA_PYTHON.is_file():
        pytest.skip("CASA Python is unavailable")
    expected = {}
    for name, case in CASES.items():
        if "error" in case:
            continue
        stem = name + ".out"
        assert run(name, stem) is None
        expected.update({stem + suffix: product for suffix, product in case["products"].items()})
    probe = """
import json
import sys
from pathlib import Path
sys.path.insert(0, sys.argv[1])
from immoments_oracle import snapshot, version_string
assert version_string() == "6.7.6.14"
output = {name: snapshot(Path(name)) for name in json.loads(sys.argv[2])}
Path("readback.json").write_text(json.dumps(output, allow_nan=False))
"""
    proc = subprocess.run(
        [str(CASA_PYTHON), "-I", "-c", probe, str(ORACLE), json.dumps(list(expected))],
        cwd=workspace,
        env={**os.environ, "MPLCONFIGDIR": str(workspace / "mpl")},
        capture_output=True,
        text=True,
        timeout=120,
    )
    assert proc.returncode == 0, proc.stdout + proc.stderr
    output = json.loads((workspace / "readback.json").read_text())
    assert output.keys() == expected.keys()
    for name, actual in output.items():
        reference = expected[name]
        for key in ("shape", "names", "units", "mask", "default_mask", "input_history", "task_history"):
            assert actual[key] == reference[key], (name, key)
        assert_beams(actual["beam"], reference["beam"])
        for key in ("reference_pixel", "reference_value", "first_world"):
            np.testing.assert_allclose(actual[key], reference[key], atol=1e-8, rtol=1e-10, err_msg=name)
        mask = np.asarray(reference["mask"])
        actual_pixels = np.asarray(actual["pixels"])[mask].astype(float)
        reference_pixels = np.asarray(reference["pixels"])[mask].astype(float)
        if name == "all_positive.out.weighted_dispersion_coord":
            centered, casa_raw = _cube_dispersion_expectations(
                workspace / CASES["all_positive"]["imagename"],
                CASES["all_positive"]["params"]["includepix"],
            )
            np.testing.assert_allclose(reference_pixels, casa_raw, atol=1e-5, rtol=0, err_msg=name)
            np.testing.assert_allclose(actual_pixels, centered, atol=1e-6, rtol=0, err_msg=name)
            assert np.max(np.abs(centered - casa_raw)) > 0.2
        else:
            np.testing.assert_allclose(
                actual_pixels, reference_pixels, atol=1e-6, rtol=1e-5, err_msg=name
            )


def _cube_dispersion_expectations(source, includepix):
    c_km_s = 299792.458
    image = tools.image()
    assert image.open(str(source))
    data = image.getchunk()
    mask = image.getchunk(getmask=True)
    rest = float(image.coordsys().restfrequency()["value"][0])
    vels = np.array([
        c_km_s * (1.0 - image.toworld([0, 0, 0, k])["numeric"][3] / rest)
        for k in range(data.shape[3])
    ])
    image.done()
    lo, hi = includepix
    centered = []
    casa_raw = []
    for s in range(data.shape[2]):
        for y in range(data.shape[1]):
            for x in range(data.shape[0]):
                keep = mask[x, y, s] & (data[x, y, s] >= lo) & (data[x, y, s] <= hi)
                w = data[x, y, s][keep].astype(np.float64)
                p = vels[keep]
                s0 = np.sum(w)
                mu = np.sum(w * p) / s0
                centered.append(np.sqrt(np.abs(np.sum(w * (p - mu) ** 2) / s0)))
                s2 = np.sum(w * p * p)
                mu32 = np.float32(mu)
                casa_raw.append(np.sqrt(np.abs(np.float32(s2 / s0 - np.float64(np.float32(mu32 * mu32))))))
    return np.asarray(centered), np.asarray(casa_raw)
