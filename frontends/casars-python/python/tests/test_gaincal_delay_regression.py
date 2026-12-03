# SPDX-License-Identifier: LGPL-3.0-or-later
"""Compare delay calibration to CASA and to the planted phase slopes."""

from contextlib import contextmanager
from pathlib import Path
from shutil import copytree
import sys
import tarfile

import numpy as np
import pytest

from casars import tasks, tools


@pytest.fixture(scope="module")
def delay_reference(tmp_path_factory):
    root = tmp_path_factory.mktemp("casa-gaincal-delay")
    fixture = Path(__file__).parent / "data/casa_gaincal_delay.tgz"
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


@pytest.mark.parametrize("family", ["K", "KCROSS"])
@pytest.mark.parametrize(("window", "mode"), [
    ("single", "ap"), ("single", "p"), ("single", "a"),
    ("same-width", "ap"), ("different-width", "ap"),
])
def test_gaincal_delay_and_application_match_casa(tmp_path, delay_reference, family, window, mode):
    source = delay_reference / f"{family}-{window}"
    vis = tmp_path / "input.ms"
    copytree(source / "input.ms", vis)
    caltable = tmp_path / "solved.cal"
    combined = window != "single"
    selection = "0,1" if combined else "0"
    tasks.gaincal(vis=str(vis), caltable=str(caltable), field="0", spw=selection,
                  gaintype=family, calmode=mode, combine="spw" if combined else "",
                  refant="A0", solint="inf", minsnr=0., smodel=[1., 0., 0., 0.])

    with np.load(source / f"{mode}.npz") as reference:
        with opened(caltable) as actual:
            assert actual.getkeyword("VisCal") == str(reference["VisCal"])
            for column in (
                "ANTENNA1", "ANTENNA2", "FIELD_ID", "SPECTRAL_WINDOW_ID",
                "SCAN_NUMBER", "OBSERVATION_ID", "FLAG", "PARAMERR", "SNR", "INTERVAL",
            ):
                np.testing.assert_array_equal(actual.getcol(column), reference[column], err_msg=column)
            np.testing.assert_allclose(actual.getcol("TIME"), reference["TIME"], atol=1e-4, rtol=0)
            delays = actual.getcol("FPARAM")
            np.testing.assert_allclose(delays, reference["FPARAM"], atol=2e-4, rtol=0)

        if mode == "a":
            np.testing.assert_allclose(delays, 0., atol=1e-6, rtol=0)
        elif family == "K":
            planted_ns = [[0., .41, -.56, .78, -.24], [0., -.28, .42, .10, -.69]]
            np.testing.assert_allclose(delays[:, 0], planted_ns, atol=2e-4, rtol=0)
        else:
            np.testing.assert_allclose(delays[0, 0], .63, atol=2e-4, rtol=0)
            np.testing.assert_allclose(delays[1, 0], 0., atol=1e-7, rtol=0)

        tasks.applycal(vis=str(vis), field="0", spw=selection, gaintable=[str(caltable)],
                       spwmap=[[0, 0]] if combined else [], flagbackup=False)
        with opened(vis) as actual:
            selected = actual.getcol("FIELD_ID") == 0
            for column in ("FLAG", "FLAG_ROW"):
                np.testing.assert_array_equal(actual.getcol(column)[..., selected],
                                              reference[f"applied_{column}"], err_msg=column)
            for column in ("CORRECTED_DATA", "WEIGHT", "SIGMA"):
                expected = reference[f"applied_{column}"]
                got = actual.getcol(column)[..., selected]
                difference = np.linalg.norm(got - expected) / np.linalg.norm(expected)
                assert difference < 1e-3, (column, difference)
            if mode != "a":
                corrupted = actual.getcol("DATA")[..., selected]
                expected = reference["applied_CORRECTED_DATA"]
                assert np.linalg.norm(corrupted - expected) > .01 * np.linalg.norm(expected)
