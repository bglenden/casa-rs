# SPDX-License-Identifier: LGPL-3.0-or-later
"""End-to-end Python task surface tests for sdtimeaverage, sdpolaverage, and sdfixscan."""

from __future__ import annotations

import tarfile
from pathlib import Path

import numpy as np
import pytest
from _ms_fixtures import opened, trial_store, unpack_reference
from casars import tasks, tools

REPO_ROOT = Path(__file__).resolve().parents[4]
FIXTURE_ARCHIVE = REPO_ROOT / "libs/casacore/casa-ms/tests/fixtures/mssel_test_small.ms.tgz"


def _extract_fixture(tmp_path: Path) -> Path:
    with tarfile.open(FIXTURE_ARCHIVE, "r:gz") as arc:
        arc.extractall(tmp_path, filter="data")
    return tmp_path / "mssel_test_small.ms"


def test_sdtimeaverage_and_sdpolaverage_python_surfaces(tmp_path: Path) -> None:
    ms_path = _extract_fixture(tmp_path)
    tavg_ms = tmp_path / "tavg.ms"
    pavg_ms = tmp_path / "pavg.ms"

    with pytest.raises(AssertionError, match="infile"):
        tasks.sdtimeaverage()
    with pytest.raises(AssertionError, match="infile"):
        tasks.sdpolaverage()
    with pytest.raises(AssertionError, match="datacolumn"):
        tasks.sdtimeaverage(infile=str(ms_path), datacolumn="bogus", outfile=str(tavg_ms))

    assert tasks.sdtimeaverage(
        infile=str(ms_path),
        datacolumn="data",
        spw="1",
        timebin="all",
        timespan="scan,state",
        outfile=str(tavg_ms),
    ) is None
    assert tavg_ms.is_dir()

    assert tasks.sdpolaverage(
        infile=str(tavg_ms),
        datacolumn="data",
        polaverage="stokes",
        outfile=str(pavg_ms),
    ) is None
    assert pavg_ms.is_dir()

    tb = tools.table()
    assert tb.open(str(pavg_ms / "DATA_DESCRIPTION"))
    try:
        pol_id = int(tb.getcell("POLARIZATION_ID", 0))
    finally:
        tb.done()
    assert tb.open(str(pavg_ms / "POLARIZATION"))
    try:
        corr_type = tb.getcell("CORR_TYPE", pol_id)
        assert list(corr_type) == [1]
    finally:
        tb.done()


@pytest.mark.parametrize(
    "timebin, split, expected_time, intervals",
    [("90s", 12, [40, 100], [90, 30]), ("all", 4, [15, 75], [40, 80])],
)
def test_sdtimeaverage_mixed_intervals_from_msv4(
    tmp_path: Path, timebin, split, expected_time, intervals
) -> None:
    # Twelve ten-second autocorrelations. The first flagged sample still
    # sets the left edge, but contributes neither exposure nor centroid.
    fixture = trial_store(tmp_path, "ms_trial.ms")
    source = tmp_path / "single.ms"
    tasks.split(vis=str(fixture), outputvis=str(source), antenna="0&1", datacolumn="data")
    start = 4895231290.0
    with opened(source, writable=True) as table:
        assert table.nrows() == 12
        for name in ("ANTENNA1", "ANTENNA2"):
            assert table.putcol(name, np.zeros(12, dtype=np.int32))
        for name in ("TIME", "TIME_CENTROID"):
            assert table.putcol(name, start + 10 * np.arange(12))
        assert table.putcol("SCAN_NUMBER", np.where(np.arange(12) < split, 1, 2))
        flags = np.zeros_like(table.getcol("FLAG"))
        flags[:, :, 0] = True
        assert table.putcol("FLAG", flags)
        assert table.putcol("FLAG_ROW", np.arange(12) == 0)
        assert table.putcol("WEIGHT", np.ones_like(table.getcol("WEIGHT")))
        assert table.putcol("UVW", np.zeros_like(table.getcol("UVW")))

    raw = tmp_path / "raw.ps.zarr"
    output = tmp_path / "averaged.ms"
    tasks.msconvert(vis=str(source), outputvis=str(raw), outformat="msv4", withpointing=False)
    tasks.sdtimeaverage(infile=str(raw), outfile=str(output), datacolumn="data", timebin=timebin, timespan="")
    with opened(output) as table:
        np.testing.assert_array_equal(table.getcol("INTERVAL"), intervals)
        np.testing.assert_array_equal(table.getcol("TIME") - start, expected_time)
        np.testing.assert_array_equal(table.getcol("TIME_CENTROID") - start, np.add(expected_time, [5, 0]))
        np.testing.assert_array_equal(table.getcol("EXPOSURE"), np.subtract(intervals, [10, 0]))
    with opened(output / "OBSERVATION") as table:
        np.testing.assert_array_equal(table.getcell("TIME_RANGE", 0) - start, [-5, 115])


def test_sdpolaverage_uses_selected_channels_for_hand_weights(tmp_path: Path) -> None:
    vis = unpack_reference(tmp_path, "casa_sdspectra.tar.xz") / "smooth-input.ms"
    with opened(vis, writable=True) as table:
        data = table.getcol("CORRECTED_DATA")
        data[0], data[1] = 10 + 2j, 30 + 6j
        flags = np.zeros_like(data, dtype=bool)
        flags[0, 6] = True
        flags[:, 8] = True
        weights = np.full(data.shape, 100., dtype=np.float32)
        weights[0, [4, 6, 8, 10], :] = np.array([1, 1, 20, 4])[:, None]
        weights[1, [4, 6, 8, 10], :] = np.array([3, 3, 60, 12])[:, None]
        assert table.putcol("CORRECTED_DATA", data)
        assert table.putcol("FLAG", flags)
        assert table.putcol("WEIGHT_SPECTRUM", weights)

    output = tmp_path / "hands.ms"
    tasks.sdpolaverage(infile=str(vis), polaverage="geometric", datacolumn="corrected",
                       spw="0:4~10^2", outfile=str(output))
    with opened(output) as table:
        # CASA uses unflagged hands for the data, both weights for each
        # spectrum channel and only unflagged output channels for the mean.
        np.testing.assert_array_equal(table.getcell("DATA", 0), [[25 + 5j, 30 + 6j, 0, 25 + 5j]])
        np.testing.assert_array_equal(table.getcell("FLAG", 0), [[False, False, True, False]])
        np.testing.assert_array_equal(table.getcell("WEIGHT_SPECTRUM", 0), [[4, 4, 80, 16]])
        np.testing.assert_array_equal(table.getcell("WEIGHT", 0), [8])
        np.testing.assert_allclose(table.getcell("SIGMA", 0), [1 / np.sqrt(8)])


def test_sdpolaverage_rejects_short_spectrum_before_publication(tmp_path: Path) -> None:
    vis = unpack_reference(tmp_path, "casa_sdspectra.tar.xz") / "smooth-input.ms"
    with opened(vis, writable=True) as table:
        for column in ("DATA", "FLAG", "WEIGHT_SPECTRUM", "SIGMA_SPECTRUM"):
            assert table.putcell(column, 0, table.getcell(column, 0)[:, :23])

    output = tmp_path / "short.ms"
    with pytest.raises(RuntimeError, match="Selected channel 23 is outside"):
        tasks.sdpolaverage(infile=str(vis), polaverage="stokes", outfile=str(output))
    assert not output.exists()


def test_sdfixscan_python_surface_basket_weaving_and_pressed_out(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.chdir(tmp_path)
    with pytest.raises(Exception, match="infiles should be a list of input images for Basket-Weaving"):
        tasks.sdfixscan()

    ia = tools.image()
    nx, ny = 32, 32
    yy, xx = np.meshgrid(np.arange(ny, dtype=np.float32), np.arange(nx, dtype=np.float32))
    src = np.exp(-((xx - 16.0) ** 2 + (yy - 16.0) ** 2) / 16.0)
    scan_x = tmp_path / "scan_x.im"
    scan_y = tmp_path / "scan_y.im"
    ia.fromarray(str(scan_x), src + 0.05 * (yy - 16.0), overwrite=True)
    ia.done()
    ia.fromarray(str(scan_y), src + 0.05 * (xx - 16.0), overwrite=True)
    ia.done()

    assert tasks.sdfixscan(
        infiles=[str(scan_x), str(scan_y)],
        mode="fft_mask",
        direction=[0.0, 90.0],
        maskwidth=10.0,
    ) is None
    assert (tmp_path / "sdfixscan.out.im").is_dir()

    out_pressed = tmp_path / "pressed.im"
    assert tasks.sdfixscan(
        infiles=str(scan_x),
        mode="model",
        numpoly=0,
        beamsize=300.0,
        smoothsize=2.0,
        direction=0.0,
        outfile=str(out_pressed),
        overwrite=True,
    ) is None
    assert out_pressed.is_dir()

    with pytest.raises(Exception, match="exists"):
        tasks.sdfixscan(
            infiles=str(scan_x),
            mode="model",
            numpoly=0,
            beamsize=300.0,
            smoothsize="20arcsec",
            direction=0.0,
            outfile=str(out_pressed),
            overwrite=False,
        )
