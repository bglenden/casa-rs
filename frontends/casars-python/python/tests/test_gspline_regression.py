# SPDX-License-Identifier: LGPL-3.0-or-later
"""Test gain spline knots, coefficients, and correction with independent CASA data."""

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
def spline_reference(tmp_path_factory):
    root = tmp_path_factory.mktemp("casa-gspline")
    fixture = Path(__file__).parent / "data/casa_gspline.tar.xz"
    with tarfile.open(fixture) as archive:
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


def assert_calibration_table(caltable, reference):
    with opened(caltable) as actual:
        for name in ("ANTENNA1", "FIELD_ID", "CAL_DESC_ID", "POLY_MODE", "REF_ANT",
                     "N_KNOTS_AMP", "N_KNOTS_PHASE", "N_POLY_AMP", "N_POLY_PHASE"):
            np.testing.assert_array_equal(actual.getcol(name), reference[name], err_msg=name)
        for name in ("TIME", "SPLINE_KNOTS_AMP", "SPLINE_KNOTS_PHASE"):
            np.testing.assert_allclose(actual.getcol(name), reference[name],
                                       rtol=0, atol=1e-5, err_msg=name)
        for name in ("POLY_COEFF_AMP", "POLY_COEFF_PHASE"):
            np.testing.assert_allclose(actual.getcol(name), reference[name],
                                       rtol=3e-6, atol=3e-6, err_msg=name)


@pytest.mark.parametrize("case", [
    "amplitude", "phase", "combined", "weighted", "wrapped",
    "other-reference", "preaveraged", "short-phase-average",
])
def test_gspline_recovers_time_varying_gains(tmp_path, spline_reference, monkeypatch, case):
    monkeypatch.chdir(tmp_path)
    with np.load(spline_reference / f"{case}.npz") as reference:
        metadata = json.loads(str(reference["metadata"]))
        vis = tmp_path / "input.ms"
        copytree(spline_reference / metadata["input"] / "source.ms", vis)
        caltable = tmp_path / "solution.cal"
        with opened(vis) as original:
            data = original.getcol("DATA")
            metadata_before = {name: original.getcol(name) for name in ("SIGMA", "WEIGHT")}
        options = dict(refant="A0", smodel=[1, 0, 0, 0]) | metadata["options"]
        result = tasks.gaincal(str(vis), str(caltable), gaintype="GSPLINE",
                               calmode=metadata["mode"], **options)
        assert list(result["solve_tables"]) == [str(caltable)]
        assert_calibration_table(caltable, reference)

        tasks.applycal(str(vis), gaintable=[str(caltable)], flagbackup=False)
        with opened(vis) as actual:
            flags = actual.getcol("FLAG")
            corrected = actual.getcol("CORRECTED_DATA")
            np.testing.assert_array_equal(flags, reference["FLAG"])
            for name, expected in metadata_before.items():
                np.testing.assert_array_equal(actual.getcol(name), expected, err_msg=name)
        np.testing.assert_allclose(corrected[~flags], reference["CORRECTED_DATA"][~flags],
                                   rtol=3e-6, atol=3e-6)
        if case in {"amplitude", "phase", "combined"}:
            # These inputs are noiseless, with a unit source before the gain corruption.
            np.testing.assert_allclose(corrected, 1., rtol=0, atol=5e-7)
            assert np.linalg.norm(data - 1.) > .1 * np.sqrt(data.size)
