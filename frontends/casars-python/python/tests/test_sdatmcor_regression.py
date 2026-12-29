# SPDX-License-Identifier: LGPL-3.0-or-later
"""Check the atmospheric correction itself against CASA, including unchanged windows."""

from contextlib import contextmanager
import json
from shutil import copytree

import numpy as np
import pytest

from casars import tasks
from _ms_fixtures import opened, unpack_reference


@pytest.fixture(scope="module")
def atmosphere_reference(tmp_path_factory):
    return unpack_reference(tmp_path_factory.mktemp("casa-sdatmcor"), "casa_sdatmcor.tar.xz")


@contextmanager
def selected_window(table, window):
    selection = table.query(f"DATA_DESC_ID == {window}")
    try:
        yield selection
    finally:
        assert selection.close()


def assert_window(output, input_table, reference, default, case, window):
    with selected_window(output, window) as actual, selected_window(input_table, window) as source:
        np.testing.assert_array_equal(actual.getcol("TIME"), source.getcol("TIME"))
        np.testing.assert_array_equal(actual.getcol("ANTENNA1"), source.getcol("ANTENNA1"))
        raw = source.getcol("DATA")
        flags = actual.getcol("FLAG")
        np.testing.assert_array_equal(flags, reference[f"{window}_FLAG"])
        spectrum = actual.getcol("DATA")
        expected = reference[f"{window}_DATA"]
        np.testing.assert_array_equal(spectrum.imag, raw.imag)
        np.testing.assert_allclose(spectrum, expected, rtol=1e-4, atol=8e-4)

        if case == "selected-window" and window == 23:
            np.testing.assert_array_equal(spectrum, raw)
            return
        measured = (spectrum - raw)[~flags]
        expected_correction = (expected - raw)[~flags]
        assert expected_correction.size > 0
        scale = np.linalg.norm(expected_correction)
        assert scale > .01 * np.sqrt(expected_correction.size)
        assert np.linalg.norm(measured - expected_correction) < 1e-3 * scale
        if case == "scaled":
            factors = {19: 1.35, 23: .65}
            default_correction = (default[f"{window}_DATA"] - raw)[~flags]
            np.testing.assert_allclose(measured, factors[window] * default_correction,
                                       rtol=1e-3, atol=8e-4)


@pytest.mark.parametrize("case", ["default", "selected-window", "scaled", "profile"])
def test_sdatmcor_changes_only_selected_spectra(tmp_path, atmosphere_reference, monkeypatch, case):
    monkeypatch.setenv("OMP_NUM_THREADS", "2")
    infile = tmp_path / "input.ms"
    copytree(atmosphere_reference / "atmosphere-input.ms", infile)
    output = tmp_path / "corrected.ms"
    with np.load(atmosphere_reference / f"{case}.npz") as reference, \
            np.load(atmosphere_reference / "default.npz") as default:
        options = json.loads(str(reference["options"]))
        tasks.sdatmcor(str(infile), outfile=str(output), **options)
        with opened(output) as actual, opened(infile) as original:
            for key in ("DATA_DESC_ID", "TIME", "SCAN_NUMBER", "FIELD_ID", "STATE_ID",
                        "ANTENNA1", "ANTENNA2", "OBSERVATION_ID", "FLAG_ROW", "WEIGHT", "SIGMA"):
                np.testing.assert_array_equal(actual.getcol(key), reference[key], err_msg=key)
            windows = np.unique(actual.getcol("DATA_DESC_ID"))
            np.testing.assert_array_equal(windows, [19, 23])
            for window in windows:
                assert_window(actual, original, reference, default, case, int(window))


def test_sdatmcor_reads_the_requested_observed_column(tmp_path, atmosphere_reference):
    infile = tmp_path / "mixed.ms"
    copytree(atmosphere_reference / "atmosphere-input.ms", infile)
    imaginary = np.array([0.125, -0.25])
    with opened(infile, writable=True) as table:
        assert table.addcols({"FLOAT_DATA": {"valueType": "float", "ndim": 2}})
        for row in range(table.nrows()):
            data = table.getcell("DATA", row)
            data.imag = imaginary[:, None]
            assert table.putcell("DATA", row, data)
            assert table.putcell("FLOAT_DATA", row, 0.5 * data.real)

    complex_ms = tmp_path / "data.ms"
    float_ms = tmp_path / "float.ms"
    tasks.sdatmcor(str(infile), datacolumn="data", outfile=str(complex_ms))
    tasks.sdatmcor(str(infile), datacolumn="float_data", outfile=str(float_ms))

    # CASA substitutes FLOAT_DATA on a mixed input. Its DATA-only correction
    # is real and depends only on the observing conditions and instrument.
    with opened(complex_ms) as observed, opened(float_ms) as single, \
            opened(atmosphere_reference / "atmosphere-input.ms") as original, \
            np.load(atmosphere_reference / "default.npz") as reference:
        for window in (19, 23):
            with selected_window(observed, window) as rows:
                data = rows.getcol("DATA")
            expected = reference[f"{window}_DATA"].real
            np.testing.assert_array_equal(data.imag, np.broadcast_to(imaginary[:, None, None], data.shape))
            np.testing.assert_allclose(data.real, expected, rtol=1e-4, atol=8e-4)
            with selected_window(original, window) as raw, selected_window(single, window) as rows:
                expected_float = expected - 0.5 * raw.getcol("DATA").real
                np.testing.assert_allclose(rows.getcol("FLOAT_DATA"), expected_float, rtol=1e-4, atol=8e-4)
