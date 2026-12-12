# SPDX-License-Identifier: LGPL-3.0-or-later
"""Check independent CASA radiometer retrieval and corrected science phases."""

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
def wvr_reference(tmp_path_factory):
    root = tmp_path_factory.mktemp("casa-wvr")
    fixture = Path(__file__).parent / "data/casa_wvrgcal.tar.xz"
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


def assert_wvr_solution(caltable, reference):
    with opened(caltable) as actual:
        assert actual.getkeyword("VisCal") == "T Jones"
        for column in (
            "TIME", "FIELD_ID", "SPECTRAL_WINDOW_ID", "ANTENNA1", "ANTENNA2", "INTERVAL",
            "SCAN_NUMBER", "OBSERVATION_ID", "FLAG", "PARAMERR", "SNR",
        ):
            np.testing.assert_array_equal(actual.getcol(column), reference[column], err_msg=column)
        expected = reference["CPARAM"]
        estimated = actual.getcol("CPARAM")
        assert estimated.shape == expected.shape
        error = np.linalg.norm(estimated - expected) / np.linalg.norm(expected)
        assert error < 1e-3, error
    with opened(caltable / "HISTORY") as history:
        assert history.nrows() == 1
        assert "WVR" in history.getcell("APPLICATION", 0)


def assert_science_phases(vis, caltable, reference):
    tasks.applycal(str(vis), spw="0", gaintable=[str(caltable)], calwt=False, flagbackup=False)
    with opened(vis) as actual:
        rows = np.flatnonzero(actual.getcol("DATA_DESC_ID") == 0)
        flags = np.stack([actual.getcell("FLAG", int(row)) for row in rows])
        corrected = np.stack([actual.getcell("CORRECTED_DATA", int(row)) for row in rows])
    np.testing.assert_array_equal(flags, reference["applied_FLAG"])
    expected = reference["applied_CORRECTED_DATA"][~flags]
    error = np.linalg.norm(corrected[~flags] - expected) / np.linalg.norm(expected)
    assert error < 1e-3, error
    # Uncorrected science visibilities were all 1 Jy with zero phase.
    assert np.max(np.abs(expected - 1.)) > 1e-2


@pytest.mark.parametrize("case", [
    "seed-0", "seed-27", "continuum-False", "continuum-True", "segmented", "pointing",
    "two-fits", "time-offset", "source-flag", "tied-sources", "smooth-scale",
    "dispersed-window", "good-fraction", "antenna-distance",
])
def test_wvrgcal_solution_matches_casa(tmp_path, wvr_reference, monkeypatch, case):
    with np.load(wvr_reference / f"{case}.npz") as reference:
        metadata = json.loads(str(reference["metadata"]))
        if metadata["options"].get("disperse"):
            monkeypatch.setenv("WVRGCAL_DISPDIR", str(wvr_reference))
        vis = tmp_path / "input.ms"
        copytree(wvr_reference / metadata["vis"], vis)
        caltable = tmp_path / "wvr.cal"
        if metadata["tool"]:
            logfile = tmp_path / "wvr.log"
            status = tools.wvr().gcal(str(vis), str(caltable), logfile=str(logfile),
                                      **metadata["options"])
            assert status == int(reference["report_status"])
            report = logfile.read_text()
            assert "Disc (um)" in report and "Expected performance" in report
        else:
            report = tasks.wvrgcal(str(vis), str(caltable), **metadata["options"])
            keys = {key.removeprefix("report_") for key in reference.files
                    if key.startswith("report_")}
            assert set(report) == keys
            for key in keys - {"RMS_um", "Disc_um"}:
                np.testing.assert_array_equal(report[key], reference[f"report_{key}"], err_msg=key)
            for key in ("RMS_um", "Disc_um"):
                baseline = reference[f"report_{key}"]
                tolerance = .1 if case.startswith("seed-") else .001
                np.testing.assert_allclose(report[key], baseline, rtol=1e-3,
                                           atol=tolerance, err_msg=key)
        assert_wvr_solution(caltable, reference)
        if "applied_CORRECTED_DATA" in reference:
            assert_science_phases(vis, caltable, reference)


@pytest.mark.parametrize("case", ["seed-0", "continuum-True"])
def test_msv4_wvr_sky_solution_matches_casa(tmp_path, wvr_reference, case):
    with np.load(wvr_reference / f"{case}.npz") as reference:
        metadata = json.loads(str(reference["metadata"]))
        source = tmp_path / "radiometer.ms"
        copytree(wvr_reference / metadata["vis"], source)
        store = tmp_path / "radiometer.ps.zarr"
        tasks.msconvert(vis=str(source), outputvis=str(store), outformat="msv4", withpointing=False)
        caltable = tmp_path / "wvr.cal"
        if metadata["tool"]:
            log = tmp_path / "wvr.log"
            status = tools.wvr().gcal(str(store), str(caltable), logfile=str(log),
                                      **metadata["options"])
            assert status == int(reference["report_status"])
            assert "Expected performance" in log.read_text()
        else:
            report = tasks.wvrgcal(str(store), str(caltable), **metadata["options"])
            assert set(report) == {k.removeprefix("report_") for k in reference.files
                                   if k.startswith("report_")}
            for key, value in report.items():
                expected = reference[f"report_{key}"]
                if key == "Name":
                    # The processing set persists antenna identifiers with station suffixes.
                    with opened(source / "ANTENNA") as antenna:
                        station = antenna.getcol("STATION")
                    expected = [f"{name}_{pad}" for name, pad in zip(expected, station, strict=True)]
                if key in ("RMS_um", "Disc_um"):
                    np.testing.assert_allclose(value, expected, rtol=1e-3, atol=.1)
                else:
                    np.testing.assert_array_equal(value, expected)
        assert_wvr_solution(caltable, reference)
        with opened(caltable) as table:
            assert table.getkeyword("MSName") == store.name
        if "applied_CORRECTED_DATA" in reference:
            assert_science_phases(source, caltable, reference)
