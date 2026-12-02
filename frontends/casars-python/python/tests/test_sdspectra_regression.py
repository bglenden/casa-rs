# SPDX-License-Identifier: LGPL-3.0-or-later
"""Check independent CASA fits and spectra for single-dish observations."""

from contextlib import contextmanager
import json
from pathlib import Path
from shutil import copytree
import sys
import tarfile

import numpy as np
import pytest

from casars import tasks, tools


@pytest.fixture(scope="module")
def reference_root(tmp_path_factory):
    root = tmp_path_factory.mktemp("casa-sdspectra")
    path = Path(__file__).parent / "data/casa_sdspectra.tar.xz"
    with tarfile.open(path) as archive:
        options = {"filter": "data"} if sys.version_info >= (3, 12) else {}
        archive.extractall(root, **options)
    return root


@contextmanager
def opened(path):
    table = tools.table()
    assert table.open(str(path))
    try:
        yield table
    finally:
        assert table.close()


def assert_fit_report(actual, reference):
    left = reference.read_text().splitlines()
    right = actual.read_text().splitlines()
    assert right[0] == left[0]
    for want, got in zip(left[1:], right[1:], strict=True):
        a, b = want.split("\t"), got.split("\t")
        assert a[:8] == b[:8]
        np.testing.assert_allclose(np.asarray(b[8:11], float), np.asarray(a[8:11], float),
                                   rtol=2e-4, atol=4e-5)


@pytest.mark.parametrize("case", ["separate", "joint", "lorentzian", "polarization",
                                  "time-polarization"])
def test_sdfit_line_parameters_match_casa(tmp_path, reference_root, case):
    reference = json.loads((reference_root / f"{case}.json").read_text())
    vis = tmp_path / "input.ms"
    copytree(reference_root / reference["source"], vis)
    report = tmp_path / "fits.txt"
    actual = tasks.sdfit(str(vis), outfile=str(report), **reference["options"])
    assert actual["nfit"] == reference["result"]["nfit"]
    for key in ("cent", "peak", "fwhm"):
        for got, expected in zip(actual[key], reference["result"][key], strict=True):
            np.testing.assert_allclose(got, expected, rtol=2e-4, atol=4e-5, err_msg=key)
    assert_fit_report(report, reference_root / f"{case}.txt")
    if case == "lorentzian":
        fitted = [actual[key][0][0][0] for key in ("peak", "cent", "fwhm")]
        np.testing.assert_allclose(fitted, [4.5, 52.2, 10.1], rtol=0, atol=.08)
    if case == "polarization":
        assert actual["nfit"][0] == 1
        assert actual["peak"][0][0][0] == pytest.approx(6.8, abs=.02)


@pytest.mark.parametrize("kernel", ["gaussian", "boxcar"])
def test_sdsmooth_spectra_and_flags_match_casa(tmp_path, reference_root, kernel):
    with np.load(reference_root / f"{kernel}.npz") as expected:
        options = json.loads(str(expected["options"]))
        vis = tmp_path / "input.ms"
        copytree(reference_root / "smooth-input.ms", vis)
        output = tmp_path / "convolved.ms"
        tasks.sdsmooth(str(vis), outfile=str(output), **options)
        with opened(output) as actual:
            for key in ("TIME", "DATA_DESC_ID", "FIELD_ID", "ANTENNA1", "ANTENNA2", "FLAG", "FLAG_ROW"):
                np.testing.assert_array_equal(actual.getcol(key), expected[key], err_msg=key)
            for key in ("DATA", "WEIGHT", "SIGMA", "WEIGHT_SPECTRUM", "SIGMA_SPECTRUM"):
                np.testing.assert_allclose(actual.getcol(key), expected[key], rtol=2e-6, atol=1e-5,
                                           err_msg=key)
            smoothed = actual.getcell("DATA", 0)
            timestamp = actual.getcell("TIME", 0)
        with opened(vis) as original:
            index = int(np.flatnonzero(original.getcol("TIME") == timestamp)[0])
            name = "CORRECTED_DATA" if options.get("datacolumn") else "DATA"
            raw = original.getcell(name, index).real
            flags = original.getcell("FLAG", index)
        assert np.linalg.norm(smoothed - raw) > 0.05 * np.linalg.norm(raw)
        if kernel == "boxcar":
            # An interior sample is the four-point mean, with flagged channels contributing zero.
            np.testing.assert_allclose(smoothed[:, 50], np.where(flags, 0., raw)[:, 48:52].mean(1),
                                       rtol=0, atol=1e-5)
