# SPDX-License-Identifier: LGPL-3.0-or-later
"""Check VLBI fringe solutions and corrected visibilities against CASA."""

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
def fringe_reference(tmp_path_factory):
    root = tmp_path_factory.mktemp("casa-fringe")
    fixture = Path(__file__).parent / "data/casa_fringefit.tar.xz"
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


def assert_fringe_table(caltable, reference, case):
    with opened(caltable) as actual:
        assert actual.getkeyword("VisCal") == str(reference["VisCal"])
        for column in (
            "ANTENNA1", "ANTENNA2", "FIELD_ID", "SPECTRAL_WINDOW_ID", "SCAN_NUMBER",
            "OBSERVATION_ID", "INTERVAL", "FLAG", "PARAMERR",
        ):
            np.testing.assert_array_equal(actual.getcol(column), reference[column], err_msg=column)
        np.testing.assert_allclose(actual.getcol("TIME"), reference["TIME"], rtol=0, atol=2e-5)
        np.testing.assert_allclose(actual.getcol("SNR"), reference["SNR"], rtol=1e-3, atol=1e-3)
        params = actual.getcol("FPARAM")
        expected = reference["FPARAM"]
        phase_error = np.angle(np.exp(1j * (params[0::4] - expected[0::4])))
        # Separate-window phases can be unwrapped by hundreds of turns.
        # Include two float32 steps at the stored phase magnitude.
        phase_limit = 2e-4 + 2 * np.abs(np.spacing(expected[0::4].astype(np.float32)))
        np.testing.assert_array_less(np.abs(phase_error), phase_limit)
        np.testing.assert_allclose(params[1::4], expected[1::4], rtol=0, atol=1e-3)
        np.testing.assert_allclose(params[2::4], expected[2::4], rtol=0, atol=1e-17)
        np.testing.assert_allclose(params[3::4], expected[3::4], rtol=1e-3,
                                   atol=2. if case == "dispersion" else 1e-6)
    with opened(caltable / "SPECTRAL_WINDOW") as actual:
        for column in ("CHAN_FREQ", "REF_FREQUENCY", "CHAN_WIDTH", "NUM_CHAN"):
            np.testing.assert_allclose(actual.getcol(column), reference[column],
                                       rtol=0, atol=.01, err_msg=column)
    return params


@pytest.mark.parametrize("case", [
    "fft", "global", "zero-rates", "phase-only", "noncontiguous", "low-snr",
    "reference-switch", "stokes", "parallel", "multiband-True", "multiband-False",
    "dispersion", "msv4-fft", "msv4-global", "msv4-low-snr", "msv4-reference-switch",
])
def test_fringefit_and_application_match_casa(tmp_path, fringe_reference, case):
    msv4 = case.startswith("msv4-")
    case = case.removeprefix("msv4-")
    with np.load(fringe_reference / f"{case}.npz") as reference:
        options = json.loads(str(reference["options"]))
        vis = tmp_path / "input.ms"
        copytree(fringe_reference / options["vis"], vis)
        caltable = tmp_path / "solved.cal"
        defaults = dict(field="FLUX", refant="A0", solint="inf", minsnr=2.,
                        delaywindow=[-250., 250.], ratewindow=[-2e-12, 2e-12])
        solve_input = vis
        if msv4:
            # The model here is unity. Exercise the equivalent unmodeled input
            # and apply its table to the original science data.
            with opened(vis) as source:
                np.testing.assert_array_equal(source.getcol("MODEL_DATA"), 1.)
            observed = tmp_path / "observed.ms"
            tasks.split(vis=str(vis), outputvis=str(observed), datacolumn="data")
            solve_input = tmp_path / "observed.ps.zarr"
            tasks.msconvert(vis=str(observed), outputvis=str(solve_input), outformat="msv4",
                            withpointing=False)
            defaults.update(field="0", refant="0")
            if case == "reference-switch":
                options["solve"]["refant"] = "0,1"
        tasks.fringefit(str(solve_input), str(caltable), **(defaults | options["solve"]))
        params = assert_fringe_table(caltable, reference, case)

        if case == "global":
            planted_ns = [[0, 23, -40, 80, 42], [0, 29, -32, 95, 62]]
            planted_hz = np.array([[0, .003, -.006, .011, -.004], [0, .004, .005, .008, -.005]])
            np.testing.assert_allclose(params[1::4, 0], planted_ns, rtol=0, atol=.00025)
            np.testing.assert_allclose(params[2::4, 0] * 8.4e9, planted_hz, rtol=0, atol=3e-8)
        if case == "reference-switch":
            with opened(caltable) as actual:
                np.testing.assert_array_equal(actual.getcol("ANTENNA2")[::5], [0, 1, 1, 0])
                assert actual.getcol("FLAG").sum() == 8
        if options["apply"] is None:
            return
        tasks.applycal(str(vis), field="FLUX", gaintable=[str(caltable)], flagbackup=False,
                       **options["apply"])
        with opened(vis) as actual:
            selected = actual.getcol("FIELD_ID") == 0
            flags = actual.getcol("FLAG")[..., selected]
            np.testing.assert_array_equal(flags, reference["corrected_flags"])
            valid = ~flags
            expected = reference["CORRECTED_DATA"][valid]
            corrected = actual.getcol("CORRECTED_DATA")[..., selected][valid]
            rms = np.linalg.norm(corrected - expected) / np.linalg.norm(expected)
            assert rms < 1e-3, rms
            if case == "global":
                uncorrected = actual.getcol("DATA")[..., selected][valid]
                assert np.linalg.norm(uncorrected - expected) > .1 * np.linalg.norm(expected)
                # The planted rate is in cycles/s at the first channel.
                # Application propagates phase at the calibration band center.
                time = actual.getcol("TIME")
                a, b = (actual.getcol(key)[selected] for key in ("ANTENNA1", "ANTENNA2"))
                baseline_rate = planted_hz[:, a] - planted_hz[:, b]
                band_offset = (8.4155e9 - 8.4e9) / 8.4e9
                residual = np.exp(-2j * np.pi * band_offset * baseline_rate
                                  * (time[selected] - time.min()))
                np.testing.assert_allclose(actual.getcol("CORRECTED_DATA")[..., selected],
                                           np.broadcast_to(residual[:, None, :], flags.shape),
                                           rtol=0, atol=1e-3)
