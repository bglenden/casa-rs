# SPDX-License-Identifier: LGPL-3.0-or-later

import shutil
from pathlib import Path

import numpy as np
import pytest
from _ms_fixtures import opened, prepare_multi_spw_stores, prepare_store
from casars import tasks, tools
from test_fluxscale_formats import snapshot_tree


def _msv4_partition_dir(store):
    root = Path(store)
    for child in sorted(root.iterdir()):
        if child.is_dir() and (child / "VISIBILITY").is_dir():
            return child
    raise AssertionError(f"no MSv4 partition directory under {store}")


def _read_msv2_main(ms_path, sort_by_key=False):
    table = tools.table()
    assert table.open(str(ms_path))
    try:
        cols = set(table.colnames())
        data = table.getcol("DATA")
        corrected = table.getcol("CORRECTED_DATA") if "CORRECTED_DATA" in cols else None
        flag = table.getcol("FLAG")
        weight = table.getcol("WEIGHT_SPECTRUM") if "WEIGHT_SPECTRUM" in cols else None
        scalar_weight = table.getcol("WEIGHT")
        if sort_by_key:
            order = np.lexsort((
                table.getcol("ANTENNA2"),
                table.getcol("ANTENNA1"),
                table.getcol("FIELD_ID"),
                table.getcol("DATA_DESC_ID"),
                table.getcol("TIME"),
            ))
            data = data[..., order]
            corrected = corrected[..., order] if corrected is not None else None
            flag = flag[..., order]
            weight = weight[..., order] if weight is not None else None
            scalar_weight = scalar_weight[..., order]
        return {
            "data": data,
            "corrected": corrected,
            "flag": flag,
            "weight_spectrum": weight,
            "weight": scalar_weight,
        }
    finally:
        assert table.close()


def _normalized_rms(actual, expected):
    diff = actual - expected
    denom = np.sqrt(np.mean(np.abs(expected) ** 2))
    return float(np.sqrt(np.mean(np.abs(diff) ** 2)) / max(denom, 1e-12))


def test_applycal_msv2_msv4_parity_modes(tmp_path, monkeypatch):
    prepare_store(tmp_path, monkeypatch, "ms_trial.ms")
    prepare_store(tmp_path, monkeypatch, "ms_trial.ps.zarr")

    tasks.gaincal(
        vis="ms_trial.ms",
        caltable="g_v2.cal",
        gaintype="G",
        calmode="ap",
        solint="60s",
        refant="0",
        smodel=[1.0, 0.0, 0.0, 0.0],
    )
    tasks.bandpass(
        vis="ms_trial.ms",
        caltable="b_v2.cal",
        bandtype="B",
        solint="inf",
        refant="0",
        smodel=[1.0, 0.0, 0.0, 0.0],
    )

    shutil.copytree("ms_trial.ms", "v2_calflag.ms")
    shutil.copytree("ms_trial.ps.zarr", "v4_calflag.ps.zarr")

    base_v4_before = snapshot_tree(Path("v4_calflag.ps.zarr") / "ms_trial_0" / "VISIBILITY")
    tasks.applycal(
        vis="v2_calflag.ms",
        gaintable=["g_v2.cal", "b_v2.cal"],
        calwt=[True, True],
        applymode="calflag",
        flagbackup=False,
    )
    tasks.applycal(
        vis="v4_calflag.ps.zarr",
        gaintable=["g_v2.cal", "b_v2.cal"],
        calwt=[True, True],
        applymode="calflag",
        flagbackup=False,
    )
    assert snapshot_tree(Path("v4_calflag.ps.zarr") / "ms_trial_0" / "VISIBILITY") == base_v4_before
    assert (_msv4_partition_dir("v4_calflag.ps.zarr") / "VISIBILITY_CORRECTED").is_dir()

    tasks.msconvert(vis="v4_calflag.ps.zarr", outputvis="v4_calflag_roundtrip.ms", outformat="msv2")
    v2 = _read_msv2_main("v2_calflag.ms")
    v4 = _read_msv2_main("v4_calflag_roundtrip.ms")

    assert v2["corrected"] is not None
    assert v4["corrected"] is not None
    assert np.array_equal(v2["flag"], v4["flag"])
    assert _normalized_rms(v4["corrected"], v2["corrected"]) < 1e-5
    w2 = v2["weight_spectrum"][:, 0, :] if v2["weight_spectrum"] is not None else v2["weight"]
    w4 = v4["weight_spectrum"][:, 0, :] if v4["weight_spectrum"] is not None else v4["weight"]
    assert _normalized_rms(w4, w2) < 1e-5

    # Flagonlystrict matches MSv2 flags without creating VISIBILITY_CORRECTED.
    shutil.copytree("ms_trial.ms", "v2_fstrict.ms")
    shutil.copytree("ms_trial.ps.zarr", "v4_fstrict.ps.zarr")
    tasks.applycal(
        vis="v2_fstrict.ms",
        gaintable=["g_v2.cal"],
        applymode="flagonlystrict",
        flagbackup=False,
    )
    tasks.applycal(
        vis="v4_fstrict.ps.zarr",
        gaintable=["g_v2.cal"],
        applymode="flagonlystrict",
        flagbackup=False,
    )
    tasks.msconvert(vis="v4_fstrict.ps.zarr", outputvis="v4_fstrict_rt.ms", outformat="msv2")
    assert np.array_equal(
        _read_msv2_main("v2_fstrict.ms")["flag"],
        _read_msv2_main("v4_fstrict_rt.ms")["flag"],
    )
    assert not (_msv4_partition_dir("v4_fstrict.ps.zarr") / "VISIBILITY_CORRECTED").exists()

    # Trial mode leaves an MSv4 store byte-for-byte unchanged even without flagbackup=False.
    trial_before = snapshot_tree("ms_trial.ps.zarr")
    tasks.applycal(vis="ms_trial.ps.zarr", gaintable=["g_v2.cal"], applymode="trial")
    assert snapshot_tree("ms_trial.ps.zarr") == trial_before

    # Calonly succeeds with default flagbackup=True because it does not write flags.
    shutil.copytree("ms_trial.ps.zarr", "v4_calonly.ps.zarr")
    tasks.applycal(vis="v4_calonly.ps.zarr", gaintable=["g_v2.cal"], applymode="calonly")
    assert (_msv4_partition_dir("v4_calonly.ps.zarr") / "VISIBILITY_CORRECTED").is_dir()
    assert set(tasks.flagmanager(vis="v4_calonly.ps.zarr", mode="list")) == {"MS"}

    # Flagonly leaves corrected group absent while propagating flags cleanly when flagbackup=False.
    shutil.copytree("ms_trial.ps.zarr", "v4_flagonly.ps.zarr")
    tasks.applycal(
        vis="v4_flagonly.ps.zarr",
        gaintable=["g_v2.cal"],
        applymode="flagonly",
        flagbackup=False,
    )
    assert not (_msv4_partition_dir("v4_flagonly.ps.zarr") / "VISIBILITY_CORRECTED").exists()


def test_applycal_literal_comma_selects_one_gain_table(tmp_path, monkeypatch):
    vis = "ms_trial.ms"
    prepare_store(tmp_path, monkeypatch, vis)
    literal = "first.cal,second.cal"
    # Each interpretation names valid tables, but only one has gain 3.
    for name, gain in [("first.cal", 2.0), ("second.cal", 4.0), (literal, 3.0)]:
        tasks.gencal(vis=vis, caltable=name, caltype="amp", parameter=[gain])
    before = _read_msv2_main(vis)
    tasks.applycal(vis=vis, gaintable=literal, applymode="calonly", calwt=True, flagbackup=False)
    after = _read_msv2_main(vis)
    np.testing.assert_allclose(after["corrected"], before["data"] / 9, rtol=3e-7)
    np.testing.assert_allclose(after["weight"], before["weight"] * 81, rtol=3e-7)
    np.testing.assert_array_equal(after["flag"], before["flag"])


def test_applycal_refuses_zero_dimensional_table_before_backup(tmp_path, monkeypatch):
    vis = "ms_trial.ms"
    prepare_store(tmp_path, monkeypatch, vis)
    tasks.gencal(vis=vis, caltable="gain.cal", caltype="amp", parameter=[2.0])
    before = snapshot_tree(vis)
    with pytest.raises(AssertionError) as exc:
        tasks.applycal(vis=vis, gaintable=np.array("gain.cal"))
    assert str(exc.value) == "{'gaintable': ['must be of cPathVec type']}"
    assert snapshot_tree(vis) == before
    assert not Path(f"{vis}.flagversions").exists()

    tasks.applycal(vis=vis, gaintable=np.array(["gain.cal"]), applymode="calonly", calwt=False)
    with opened(vis) as table:
        np.testing.assert_array_equal(table.getcol("CORRECTED_DATA"), table.getcol("DATA") / 4)


@pytest.mark.parametrize(("spwmap", "divisors"), [
    ([1, 0], [64, 256]),
    ([[1, 0], [0, 0], "unused"], [64, 16]),
])
def test_applycal_maps_each_active_table_by_spectral_window(tmp_path, monkeypatch, spwmap, divisors):
    native, store = prepare_multi_spw_stores(tmp_path, monkeypatch)
    gains = ["first.cal", "second.cal"]
    for path, amplitudes in zip(gains, ([2, 4], [2, 8]), strict=True):
        tasks.gencal(vis=native, caltable=path, caltype="amp", parameter=[1.0])
        with opened(path, writable=True) as table:
            values = table.getcol("CPARAM")
            values[:] = np.array(amplitudes)[table.getcol("SPECTRAL_WINDOW_ID")]
            assert table.putcol("CPARAM", values)

    for path in (native, store):
        tasks.applycal(vis=path, gaintable=gains, spwmap=spwmap, calwt=False,
                       applymode="calonly", flagbackup=False)
    tasks.msconvert(vis=store, outputvis="mapped.ms", outformat="msv2")
    # Both antennas see the same amplitude, so each table contributes its square.
    # A flat map applies only to table 0. The third nested entry is never used.
    for path in (native, "mapped.ms"):
        with opened(path) as table:
            windows = table.getcol("DATA_DESC_ID")
            assert set(windows) == {0, 1}
            expected = table.getcol("DATA") / np.array(divisors)[windows]
            np.testing.assert_array_equal(table.getcol("CORRECTED_DATA"), expected)


def test_applycal_msv4_selection_and_strict_parity(tmp_path, monkeypatch):
    ms_v2, _ = prepare_multi_spw_stores(tmp_path, monkeypatch)
    # Offset field 1 so gainfield='nearest' resolves unambiguously to field 0.
    table = tools.table()
    assert table.open(f"{ms_v2}/FIELD", nomodify=False)
    try:
        for col in ("PHASE_DIR", "DELAY_DIR", "REFERENCE_DIR"):
            direction = table.getcell(col, 0)
            assert table.putcell(col, 1, direction + np.array([[0.1], [0.0]]))
    finally:
        assert table.close()
    ms_v4 = "ms_trial_multi_distinct.ps.zarr"
    tasks.msconvert(vis=ms_v2, outputvis=ms_v4, outformat="msv4", withpointing=False)

    tasks.gaincal(
        vis=ms_v2,
        caltable="g_spw0.cal",
        spw="0",
        gaintype="G",
        calmode="ap",
        solint="60s",
        refant="0",
        smodel=[1.0, 0.0, 0.0, 0.0],
    )

    shutil.copytree(ms_v2, "v2_strict.ms")
    shutil.copytree(ms_v4, "v4_strict.ps.zarr")

    tasks.applycal(
        vis="v2_strict.ms",
        gaintable=["g_spw0.cal"],
        gainfield=["nearest"],
        applymode="calflagstrict",
        flagbackup=False,
    )
    tasks.applycal(
        vis="v4_strict.ps.zarr",
        gaintable=["g_spw0.cal"],
        gainfield=["nearest"],
        applymode="calflagstrict",
        flagbackup=False,
    )

    tasks.msconvert(vis="v4_strict.ps.zarr", outputvis="v4_strict_roundtrip.ms", outformat="msv2")
    v2 = _read_msv2_main("v2_strict.ms", sort_by_key=True)
    v4 = _read_msv2_main("v4_strict_roundtrip.ms", sort_by_key=True)
    assert np.array_equal(v2["flag"], v4["flag"])
    unflagged = ~v2["flag"]
    assert _normalized_rms(v4["corrected"][unflagged], v2["corrected"][unflagged]) < 1e-5


def test_applycal_msv4_refusals(tmp_path, monkeypatch):
    prepare_store(tmp_path, monkeypatch, "ms_trial.ms")
    prepare_store(tmp_path, monkeypatch, "ms_trial.ps.zarr")

    tasks.gaincal(
        vis="ms_trial.ms",
        caltable="g_ref.cal",
        gaintype="G",
        calmode="ap",
        solint="60s",
        refant="0",
        smodel=[1.0, 0.0, 0.0, 0.0],
    )

    before = snapshot_tree("ms_trial.ps.zarr")
    # Mismatched caltable SPECTRAL_WINDOW identity must refuse before creating VISIBILITY_CORRECTED.
    table = tools.table()
    assert table.open("g_ref.cal/SPECTRAL_WINDOW", nomodify=False)
    try:
        freqs = table.getcell("CHAN_FREQ", 0)
        assert table.putcell("CHAN_FREQ", 0, freqs + 5.0e8)
        assert table.putcell("REF_FREQUENCY", 0, float(table.getcell("REF_FREQUENCY", 0)) + 5.0e8)
    finally:
        assert table.close()

    with pytest.raises(AssertionError, match="spectral-window identity"):
        tasks.applycal(
            vis="ms_trial.ps.zarr",
            gaintable=["g_ref.cal"],
            applymode="calflag",
        )
    assert snapshot_tree("ms_trial.ps.zarr") == before

    # Restore SPECTRAL_WINDOW, then verify default gainfield="" rejects FIELD mismatch
    # while ANTENNA mismatch is also rejected before mutation.
    assert table.open("g_ref.cal/SPECTRAL_WINDOW", nomodify=False)
    try:
        freqs = table.getcell("CHAN_FREQ", 0)
        assert table.putcell("CHAN_FREQ", 0, freqs - 5.0e8)
        assert table.putcell("REF_FREQUENCY", 0, float(table.getcell("REF_FREQUENCY", 0)) - 5.0e8)
    finally:
        assert table.close()

    assert table.open("g_ref.cal/FIELD", nomodify=False)
    try:
        orig_dir = table.getcell("PHASE_DIR", 0)
        assert table.putcell("PHASE_DIR", 0, orig_dir + np.array([[0.25], [0.0]]))
    finally:
        assert table.close()
    with pytest.raises(AssertionError, match="field identity"):
        tasks.applycal(
            vis="ms_trial.ps.zarr",
            gaintable=["g_ref.cal"],
            applymode="calflag",
            flagbackup=False,
        )
    assert snapshot_tree("ms_trial.ps.zarr") == before

    assert table.open("g_ref.cal/FIELD", nomodify=False)
    try:
        assert table.putcell("PHASE_DIR", 0, orig_dir)
    finally:
        assert table.close()

    assert table.open("g_ref.cal/ANTENNA", nomodify=False)
    try:
        pos = table.getcell("POSITION", 0)
        assert table.putcell("POSITION", 0, pos + np.array([100.0, 0.0, 0.0]))
    finally:
        assert table.close()
    with pytest.raises(AssertionError, match="antenna identity"):
        tasks.applycal(
            vis="ms_trial.ps.zarr",
            gaintable=["g_ref.cal"],
            applymode="calflag",
            flagbackup=False,
        )
    assert snapshot_tree("ms_trial.ps.zarr") == before
