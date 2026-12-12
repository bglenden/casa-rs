# SPDX-License-Identifier: LGPL-3.0-or-later
"""Solve and apply polarization leakage against archived CASA 6.7.6.14."""

from contextlib import contextmanager
from pathlib import Path
from shutil import copytree
import sys
import tarfile

import numpy as np
import pytest

from casars import tasks, tools


@pytest.fixture(scope="module")
def polcal_reference(tmp_path_factory):
    root = tmp_path_factory.mktemp("casa-polcal")
    fixture = Path(__file__).parent / "data/casa_polcal_leakage.tgz"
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


def assert_casa_rms(actual, expected, label):
    difference = np.linalg.norm(actual - expected)
    scale = np.linalg.norm(expected)
    if scale > 0:
        difference /= scale
    assert difference < 1e-3, (label, difference)


@pytest.mark.parametrize("basis", ["linear", "circular"])
@pytest.mark.parametrize(
    "mode", ["D", "Df", "Df-binned", "Dlls", "Dgen", "Dfgen", "Dgen+QU", "Dfgen+QU", "Dgen+X", "Dfgen+X",
             "msv4-D", "msv4-Df", "msv4-Dlls", "msv4-Dgen", "msv4-Dfgen"]
)
def test_polarization_leakage_matches_casa(tmp_path, polcal_reference, basis, mode):
    msv4 = mode.startswith("msv4-")
    mode = mode.removeprefix("msv4-")
    source = polcal_reference / (f"{basis}-general" if "gen" in mode else basis)
    vis = tmp_path / "input.ms"
    copytree(source / "input.ms", vis)
    caltable = tmp_path / "solved.cal"
    stokes = [1.6, .18, -.11, .04 if basis == "linear" else 0.]
    options = (
        dict(poltype="Df", spw="0:2~6", solint="inf,2chan")
        if mode == "Df-binned" else dict(poltype=mode, smodel=stokes)
    )
    solve_input = vis
    if msv4:
        solve_input = tmp_path / "input.ps.zarr"
        tasks.msconvert(vis=str(vis), outputvis=str(solve_input), outformat="msv4", withpointing=False)
    tasks.polcal(vis=str(solve_input), caltable=str(caltable), field="0",
                 refant="0" if msv4 else "A0", **options)

    with np.load(source / f"{mode}.npz") as reference:
        with opened(caltable) as actual:
            assert actual.info()["subType"] == str(reference["subtype"])
            for column in (
                "ANTENNA1", "ANTENNA2", "FIELD_ID", "SPECTRAL_WINDOW_ID",
                "SCAN_NUMBER", "OBSERVATION_ID", "FLAG",
            ):
                np.testing.assert_array_equal(actual.getcol(column), reference[column], err_msg=column)
            for column in ("TIME", "INTERVAL"):
                np.testing.assert_allclose(actual.getcol(column), reference[column],
                                           atol=2e-5, rtol=0, err_msg=column)
            flags = reference["FLAG"]
            assert np.any(~flags)
            assert np.linalg.norm(reference["CPARAM"][~flags]) > 0.01
            assert_casa_rms(actual.getcol("CPARAM")[~flags], reference["CPARAM"][~flags], "CPARAM")
            for column in ("PARAMERR", "SNR"):
                assert_casa_rms(actual.getcol(column), reference[column], column)
        with opened(caltable / "SPECTRAL_WINDOW") as actual:
            np.testing.assert_allclose(actual.getcell("CHAN_FREQ", 0), reference["frequencies"],
                                       atol=1e-4, rtol=0)

        if mode != "Df-binned":
            tasks.applycal(vis=str(vis), field="0", gaintable=[str(caltable)],
                           parang=True, calwt=False, flagbackup=False)
            with opened(vis) as actual:
                selected = actual.getcol("FIELD_ID") == 0
                flags = actual.getcol("FLAG")[..., selected]
                corrupted = actual.getcol("DATA")[..., selected]
                corrected = actual.getcol("CORRECTED_DATA")[..., selected]
            np.testing.assert_array_equal(flags, reference["applied_flags"])
            valid = ~flags
            expected = reference["corrected"][valid]
            # A successful no-op cannot satisfy this fixture.
            assert np.linalg.norm(corrupted[valid] - expected) > 0.01 * np.linalg.norm(expected)
            assert_casa_rms(corrected[valid], expected, "CORRECTED_DATA")


def test_msv4_leakage_refuses_ambiguous_selection(tmp_path, polcal_reference):
    store = tmp_path / "input.ps.zarr"
    tasks.msconvert(vis=str(polcal_reference / "linear/input.ms"), outputvis=str(store),
                    outformat="msv4", withpointing=False)
    output = tmp_path / "bad.cal"
    for selectors, message in [({}, "one field and scan"),
                               ({"msselect": "SCAN_NUMBER==1"}, "whole spectral windows")]:
        with pytest.raises(RuntimeError, match=message):
            tasks.polcal(vis=str(store), caltable=str(output), poltype="D", smodel=[1.],
                         refant="0", **selectors)
        assert not output.exists()
