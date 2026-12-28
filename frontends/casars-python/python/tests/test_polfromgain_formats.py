# SPDX-License-Identifier: LGPL-3.0-or-later

import json
from pathlib import Path
import shutil

import numpy as np
import pytest

from casars import tasks, tools
from _ms_fixtures import TRIAL, prepare_multi_spw_stores
from test_fluxscale_formats import read_caltable_columns, snapshot_tree
from test_smoothcal_formats import extract_fixture, set_zarr_direction


def prepare_polfromgain_fixture(tmp_path, monkeypatch, receptor_angles):
    """Build a multi-SPW MSv2 + MSv4 pair and a wide-hour-angle G Jones caltable."""
    ms_v2, ms_v4 = prepare_multi_spw_stores(tmp_path, monkeypatch)
    table = tools.table()

    # Populate FEED with known RECEPTOR_ANGLE values before converting MSv4 again.
    assert table.open(f"{ms_v2}/FEED", nomodify=False)
    try:
        nrows = table.nrows()
        # Ensure one FEED row per (antenna, window) with the requested angle.
        if nrows == 5:
            assert table.copyrows(f"{ms_v2}/FEED", startrowin=0, startrowout=5, nrow=5)
            for ant in range(5):
                assert table.putcell("SPECTRAL_WINDOW_ID", ant, 0)
                assert table.putcell("SPECTRAL_WINDOW_ID", ant + 5, 1)
        for row in range(table.nrows()):
            spw = int(table.getcell("SPECTRAL_WINDOW_ID", row))
            slot = 0 if spw < 0 else spw
            angle = float(receptor_angles[slot])
            assert table.putcell("RECEPTOR_ANGLE", row, np.array([angle, angle + np.pi / 2.0]))
    finally:
        assert table.close()

    shutil.rmtree(ms_v4)
    tasks.msconvert(vis=ms_v2, outputvis=ms_v4, outformat="msv4", withpointing=False)

    # Create a G-Jones table with wide parallactic angle coverage in field 0, 2 SPWs, 2 antennas.
    cal = tools.calibrater()
    assert cal.open(ms_v2, addcorr=False, addmodel=False)
    assert cal.createcaltable("input.cal", "Complex", "G Jones", True)
    assert cal.close()

    assert table.open(ms_v2)
    try:
        t0 = float(table.getcol("TIME")[0])
    finally:
        assert table.close()

    times = t0 + np.arange(8, dtype=np.float64) * 2700.0
    antennas = [0, 1]
    windows = [0, 1]
    # Use a deterministic modulation across the 6-hour sweep so gains remain strictly positive.
    rows = []
    for spw in windows:
        phase_shift = 0.4 * spw
        for ant in antennas:
            for idx, epoch in enumerate(times):
                chi = -0.7 + 0.25 * idx + 0.1 * spw
                amp0 = np.sqrt(1.0 + 0.12 * np.cos(2.0 * chi + phase_shift) - 0.08 * np.sin(2.0 * chi + phase_shift))
                rows.append((epoch, ant, spw, amp0))

    total = len(rows)
    assert table.open("input.cal", nomodify=False)
    try:
        assert table.addrows(total)
        cparam = np.ones((2, 1, total), dtype=np.complex64)
        for idx, (_, _, _, amp0) in enumerate(rows):
            cparam[0, 0, idx] = np.complex64(amp0)
        for name, values in {
            "TIME": np.array([r[0] for r in rows], dtype=np.float64),
            "INTERVAL": np.full(total, 60.0),
            "FIELD_ID": np.zeros(total, dtype=np.int32),
            "ANTENNA1": np.array([r[1] for r in rows], dtype=np.int32),
            "ANTENNA2": np.zeros(total, dtype=np.int32),
            "OBSERVATION_ID": np.zeros(total, dtype=np.int32),
            "SCAN_NUMBER": np.ones(total, dtype=np.int32),
            "SPECTRAL_WINDOW_ID": np.array([r[2] for r in rows], dtype=np.int32),
            "CPARAM": cparam,
            "FLAG": np.zeros((2, 1, total), dtype=bool),
            "PARAMERR": np.ones((2, 1, total), dtype=np.float32),
            "SNR": np.full((2, 1, total), 20.0, dtype=np.float32),
            "WEIGHT": np.ones((2, 1, total), dtype=np.float32),
        }.items():
            assert table.putcol(name, values)
    finally:
        assert table.close()

    return ms_v2, ms_v4


def assert_pol_dicts_match(left, right, key_left="trial", key_right="trial_0"):
    assert set(left) == {key_left}
    assert set(right) == {key_right}
    l_windows = left[key_left]
    r_windows = right[key_right]
    assert set(l_windows) == set(r_windows) == {"Spw0", "Spw1", "SpwAve"}
    for win in l_windows:
        np.testing.assert_allclose(l_windows[win], r_windows[win], rtol=1e-12, atol=1e-12)


@pytest.mark.parametrize(
    "receptor_angles,expected_qu",
    [
        # Uniform nonzero angle across SPWs: MSv4 feed_plan writes SPECTRAL_WINDOW_ID = -1.
        ((0.25, 0.25), (0.0176066162, 0.2297097938)),
        # Distinct angles per SPW: MSv4 feed_plan writes per-SPW FEED rows.
        ((0.15, 0.55), (0.0628919471, 0.2216329968)),
    ],
)
def test_polfromgain_matches_msv2_and_msv4_across_feed_layouts(
    tmp_path, monkeypatch, receptor_angles, expected_qu,
):
    ms_v2, ms_v4 = prepare_polfromgain_fixture(tmp_path, monkeypatch, receptor_angles)
    before_v4 = snapshot_tree(ms_v4)

    res_v2 = tasks.polfromgain(
        vis=ms_v2, tablein="input.cal", caltable="norm_v2.cal", paoffset=12.5, minpacov=20.0,
    )
    res_v4 = tasks.polfromgain(
        vis=ms_v4, tablein="input.cal", caltable="norm_v4.cal", paoffset=12.5, minpacov=20.0,
    )
    assert_pol_dicts_match(res_v2, res_v4)
    # CASA 6.7.6.14 uses each antenna's longitude even at shared epochs.
    np.testing.assert_allclose(res_v2["trial"]["Spw0"][1:3], expected_qu, rtol=0, atol=2e-7)
    assert snapshot_tree(ms_v4) == before_v4

    cols_v2 = read_caltable_columns("norm_v2.cal")
    cols_v4 = read_caltable_columns("norm_v4.cal")
    for name in cols_v2:
        np.testing.assert_allclose(cols_v2[name], cols_v4[name], rtol=1e-6, atol=1e-6)

    # Read-only invocation with coverage exceeding sweep suppresses output estimates equally.
    suppressed_v2 = tasks.polfromgain(vis=ms_v2, tablein="input.cal", caltable="", minpacov=350.0)
    suppressed_v4 = tasks.polfromgain(vis=ms_v4, tablein="input.cal", caltable="", minpacov=350.0)
    assert suppressed_v2 == {"trial": {}}
    assert suppressed_v4 == {"trial_0": {}}
    assert snapshot_tree(ms_v4) == before_v4


def test_polfromgain_uses_uniform_nonzero_receptor_angle_on_every_window(tmp_path, monkeypatch):
    _, ms_v4_zero = prepare_polfromgain_fixture(tmp_path / "zero", monkeypatch, (0.0, 0.0))
    res_zero = tasks.polfromgain(vis=ms_v4_zero, tablein="input.cal", caltable="")

    _, ms_v4_rot = prepare_polfromgain_fixture(tmp_path / "rot", monkeypatch, (0.35, 0.35))
    res_rot = tasks.polfromgain(vis=ms_v4_rot, tablein="input.cal", caltable="")

    # Rotating receptor_angle by +0.35 rad rotates (Q, U) by +0.70 rad in both Spw0 and Spw1,
    # and cancelling it via paoffset restores res_zero identically on both windows.
    res_cancelled = tasks.polfromgain(
        vis=ms_v4_rot, tablein="input.cal", caltable="", paoffset=-np.degrees(0.35),
    )
    c, s = np.cos(0.70), np.sin(0.70)
    for spw in ("Spw0", "Spw1"):
        q0, u0 = res_zero["trial_0"][spw][1:3]
        q1, u1 = res_rot["trial_0"][spw][1:3]
        np.testing.assert_allclose(
            [q1, u1], [q0 * c - u0 * s, q0 * s + u0 * c], rtol=1e-10, atol=1e-10,
        )
        np.testing.assert_allclose(res_cancelled["trial_0"][spw], res_zero["trial_0"][spw], rtol=1e-10, atol=1e-10)


@pytest.mark.parametrize(
    ("subtable", "column", "reason"),
    [
        ("ANTENNA", "POSITION", "antenna identity"),
        ("FIELD", "PHASE_DIR", "field identity"),
        ("FIELD", "NUM_POLY", "polynomial FIELD"),
        ("SPECTRAL_WINDOW", "CHAN_FREQ", "spectral-window identity"),
    ],
)
def test_polfromgain_refuses_incompatible_msv4_identities_before_output(
    tmp_path, monkeypatch, subtable, column, reason,
):
    _, ms_v4 = prepare_polfromgain_fixture(tmp_path, monkeypatch, (0.15, 0.55))
    table = tools.table()
    assert table.open(f"input.cal/{subtable}", nomodify=False)
    value = table.getcell(column, 0)
    assert table.putcell(column, 0, value + 1)
    assert table.close()

    with pytest.raises(tasks.TaskParameterError, match=reason) as failure:
        tasks.polfromgain(vis=ms_v4, tablein="input.cal", caltable="bad.cal")
    assert failure.value.completion.parameter == "vis"
    assert not Path("bad.cal").exists()


def test_polfromgain_refuses_missing_msv4_receptor_angles_and_ephemeris_fields(
    tmp_path, monkeypatch,
):
    _, ms_v4 = prepare_polfromgain_fixture(tmp_path, monkeypatch, (0.15, 0.55))

    # Remove ANTENNA_RECEPTOR_ANGLE from dataset 1's antenna_xds so SPW 0 keeps receptors
    # while SPW 1 lacks stored receptor angles.
    stripped = Path("stripped.ps.zarr")
    shutil.copytree(ms_v4, stripped)
    xds_dirs = sorted(stripped.glob("*/antenna_xds"))
    assert len(xds_dirs) == 2
    for xds in xds_dirs[1:]:
        meta_path = xds / "zarr.json"
        angle_dir = xds / "ANTENNA_RECEPTOR_ANGLE"
        if angle_dir.exists():
            shutil.rmtree(angle_dir)
        meta = json.loads(meta_path.read_text())
        if "data_vars" in meta.get("attributes", {}):
            meta["attributes"]["data_vars"].pop("ANTENNA_RECEPTOR_ANGLE", None)
        meta_path.write_text(json.dumps(meta))

    with pytest.raises(tasks.TaskParameterError, match="receptor angles") as failure:
        tasks.polfromgain(vis=str(stripped), tablein="input.cal", caltable="no_angle.cal")
    assert failure.value.completion.parameter == "vis"
    assert not Path("no_angle.cal").exists()

    # Ephemeris-tracking MSv4 field -> unsupported fixed-field subtable conversion.
    extract_fixture(TRIAL / "ms_trial_ephemeris.ps.zarr.tgz", tmp_path)
    ephem = Path("ms_trial_ephemeris.ps.zarr")
    ephem_field = ephem / "ms_trial_ephemeris_0/field_and_source_base_xds"
    for name in ("SOURCE_DIRECTION", "FIELD_PHASE_CENTER_DIRECTION"):
        set_zarr_direction(ephem_field / name, 0.0, 0.0)

    with pytest.raises(tasks.TaskParameterError, match="moving FIELD") as failure:
        tasks.polfromgain(vis=str(ephem), tablein="input.cal", caltable="ephem.cal")
    assert failure.value.completion.parameter == "vis"
    assert not Path("ephem.cal").exists()


def test_polfromgain_uses_msv4_gaincal_solution_table_end_to_end(tmp_path, monkeypatch):
    ms_v2, ms_v4 = prepare_multi_spw_stores(tmp_path, monkeypatch)
    table = tools.table()
    assert table.open(f"{ms_v2}/FEED", nomodify=False)
    try:
        if table.nrows() == 5:
            assert table.copyrows(f"{ms_v2}/FEED", startrowin=0, startrowout=5, nrow=5)
            for ant in range(5):
                assert table.putcell("SPECTRAL_WINDOW_ID", ant, 0)
                assert table.putcell("SPECTRAL_WINDOW_ID", ant + 5, 1)
        for row in range(table.nrows()):
            spw = int(table.getcell("SPECTRAL_WINDOW_ID", row))
            angle = 0.15 if spw <= 0 else 0.55
            assert table.putcell("RECEPTOR_ANGLE", row, np.array([angle, angle + np.pi / 2.0]))
    finally:
        assert table.close()

    assert table.open(ms_v2, nomodify=False)
    try:
        times = np.array(table.getcol("TIME"), dtype=np.float64)
        _, inverse = np.unique(times, return_inverse=True)
        stretched = times[0] + inverse.astype(np.float64) * 2400.0
        assert table.putcol("TIME", stretched)
        assert table.putcol("TIME_CENTROID", stretched)
        assert table.putcol("FIELD_ID", np.zeros(table.nrows(), dtype=np.int32))
        assert table.putcol("SCAN_NUMBER", np.ones(table.nrows(), dtype=np.int32))
        assert table.putcol("DATA_DESC_ID", (inverse % 2).astype(np.int32))
        data = np.zeros_like(np.array(table.getcol("DATA"), dtype=np.complex64))
        mod = 1.0 + 0.02 * np.cos(0.4 * inverse.astype(np.float64))
        data[0, :, :] = mod[np.newaxis, :]
        data[-1, :, :] = 1.0
        assert table.putcol("DATA", data)
    finally:
        assert table.close()

    shutil.rmtree(ms_v4)
    tasks.msconvert(vis=ms_v2, outputvis=ms_v4, outformat="msv4", withpointing=False)
    before_v4 = snapshot_tree(ms_v4)

    tasks.gaincal(
        vis=ms_v2,
        caltable="solved_v2.cal",
        gaintype="G",
        calmode="ap",
        solint="300s",
        refant="0",
        smodel=[1.0, 0.0, 0.0, 0.0],
    )
    tasks.gaincal(
        vis=ms_v4,
        caltable="solved_v4.cal",
        gaintype="G",
        calmode="ap",
        solint="300s",
        refant="0",
        smodel=[1.0, 0.0, 0.0, 0.0],
    )

    res_v2 = tasks.polfromgain(vis=ms_v2, tablein="solved_v2.cal", caltable="pol_v2.cal", minpacov=10.0)
    res_v4 = tasks.polfromgain(vis=ms_v4, tablein="solved_v4.cal", caltable="pol_v4.cal", minpacov=10.0)
    assert snapshot_tree(ms_v4) == before_v4
    assert set(res_v2) == {"trial"}
    assert set(res_v4) == {"trial_0"}
    assert set(res_v2["trial"]) == set(res_v4["trial_0"]) == {"Spw0", "Spw1", "SpwAve"}
    for spw in ("Spw0", "Spw1", "SpwAve"):
        np.testing.assert_allclose(res_v2["trial"][spw], res_v4["trial_0"][spw], rtol=1e-6, atol=1e-6)

    cols_v2 = read_caltable_columns("pol_v2.cal")
    cols_v4 = read_caltable_columns("pol_v4.cal")
    for name in cols_v2:
        np.testing.assert_allclose(cols_v2[name], cols_v4[name], rtol=1e-5, atol=1e-5)


@pytest.mark.parametrize(
    ("column", "reason"),
    [
        ("FIELD_ID", "absent in one input"),
        ("SPECTRAL_WINDOW_ID", "absent in one input"),
        ("ANTENNA1", "absent in one input"),
    ],
)
def test_polfromgain_refuses_out_of_bounds_msv4_identities(
    tmp_path, monkeypatch, column, reason,
):
    _, ms_v4 = prepare_polfromgain_fixture(tmp_path, monkeypatch, (0.15, 0.55))
    cal = "oob.cal"
    shutil.copytree("input.cal", cal)
    table = tools.table()
    assert table.open(cal, nomodify=False)
    assert table.putcell(column, 0, 99)
    assert table.close()

    with pytest.raises(tasks.TaskParameterError, match=reason) as failure:
        tasks.polfromgain(vis=ms_v4, tablein=cal, caltable="bad_oob.cal")
    assert failure.value.completion.parameter == "vis"
    assert not Path("bad_oob.cal").exists()
