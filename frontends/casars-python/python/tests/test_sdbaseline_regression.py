# SPDX-License-Identifier: LGPL-3.0-or-later
"""Check single-dish baseline subtraction against measured CASA outcomes."""

from contextlib import contextmanager
import csv
import json
from pathlib import Path
from shutil import copytree
import sys
import tarfile

import numpy as np
import pytest

from casars import tasks, tools


@pytest.fixture(scope="module")
def baseline_reference(tmp_path_factory):
    root = tmp_path_factory.mktemp("casa-sdbaseline")
    fixture = Path(__file__).parent / "data/casa_sdbaseline.tar.xz"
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


def assert_model(baseline, reference):
    with opened(baseline) as actual:
        assert actual.getkeyword("ApplyType") == "BASELINE"
        for column in ("SCANNO", "ANTNO", "IFNO", "FREQ_ID", "TIME", "NCHAN", "APPLY",
                       "FUNC_TYPE", "FUNC_PARAM", "MASKLIST", "CLIP_ITERATION"):
            np.testing.assert_array_equal(actual.getcol(column), reference[f"fit_{column}"],
                                          err_msg=column)
        for column in ("FUNC_FPARAM", "RESULT", "RMS"):
            np.testing.assert_allclose(actual.getcol(column), reference[f"fit_{column}"],
                                       atol=2e-5, rtol=2e-6, err_msg=column)


def assert_spectra(output, reference, *, include_weights):
    with opened(output) as actual:
        for column in ("TIME", "DATA_DESC_ID", "ANTENNA1", "FIELD_ID", "FLAG", "FLAG_ROW"):
            np.testing.assert_array_equal(actual.getcol(column), reference[column], err_msg=column)
        columns = ("DATA", "WEIGHT", "SIGMA") if include_weights else ("DATA",)
        for column in columns:
            np.testing.assert_allclose(actual.getcol(column), reference[column],
                                       atol=2e-5, rtol=5e-6, err_msg=column)
        return actual.getcol("DATA")


def assert_report(report, reference):
    with reference.open() as expected, report.open() as actual:
        for left, right in zip(csv.reader(expected), csv.reader(actual), strict=True):
            assert left[:8] == right[:8]
            np.testing.assert_allclose(list(map(float, right[8:-1])),
                                       list(map(float, left[8:-1])), rtol=2e-6, atol=1e-5)
            assert left[-1] == right[-1]


@pytest.mark.parametrize("case", [
    "poly", "chebyshev", "auto-0", "auto-2", "auto-5", "spline", "sinusoid", "mixed",
])
def test_sdbaseline_fits_and_subtraction_match_casa(tmp_path, baseline_reference, case):
    with np.load(baseline_reference / f"{case}.npz") as reference:
        metadata = json.loads(str(reference["metadata"]))
        infile = tmp_path / "input.ms"
        copytree(baseline_reference / metadata["source"], infile)
        output, baseline = (tmp_path / name for name in ("residual.ms", "model.bltable"))
        options = metadata["options"]
        if metadata["parameters"]:
            options["blparam"] = str(baseline_reference / metadata["parameters"])
        report = tmp_path / "fit.csv"
        tasks.sdbaseline(str(infile), outfile=str(output), blformat=["csv", "table"],
                         bloutput=[str(report), str(baseline)], **options)
        assert_model(baseline, reference)
        assert_report(report, baseline_reference / f"{case}.csv")
        residual = assert_spectra(output, reference, include_weights=True)

        if case == "spline":
            # The synthetic cubic background has known emission in two excluded bands.
            line = np.zeros(96)
            line[24:30] = line[63:69] = 3.5
            np.testing.assert_allclose(residual, np.broadcast_to(line[None, :, None], residual.shape),
                                       rtol=0, atol=1e-5)
        if case == "sinusoid":
            np.testing.assert_allclose(residual, 0., rtol=0, atol=1e-5)
            np.testing.assert_array_equal(reference["fit_FUNC_PARAM"][:, :, 0], [[0, 3, 7]] * 2)
        if case == "auto-0":
            # Automatic line finding must keep both emission and absorption out of the fit.
            assert np.min(residual[:, 30:42].real) > 6.
            assert np.max(residual[:, 63:72].real) < -4.

        if case in {"poly", "spline", "sinusoid"}:
            # The reference residual was recorded from CASA's independent fit.
            applied = tmp_path / "applied.ms"
            tasks.sdbaseline(str(infile), blmode="apply", bltable=str(baseline), outfile=str(applied))
            assert_spectra(applied, reference, include_weights=False)
