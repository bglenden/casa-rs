# SPDX-License-Identifier: LGPL-3.0-or-later

import json
from pathlib import Path
import shutil

import numpy as np
import pytest

from casars import tasks, tools
from test_gaincal_formats import TRIAL, prepare_multi_spw_stores, prepare_store
from test_msexplore_formats import put_zarr_metadata, uncompressed_trial_msv4, zarr_metadata


POINT_SOURCE = dict(
    bandtype="B", combine="", solint="60s", smodel=[1, 0, 0, 0], refant="0", minblperant=2,
)


@pytest.mark.parametrize("store", ["ms_trial.ms", "ms_trial.ps.zarr"])
def test_bandpass_solves_every_channel_for_both_formats(tmp_path, monkeypatch, store):
    prepare_store(tmp_path, monkeypatch, store)
    result = tasks.bandpass(vis=store, caltable="solved.cal", **POINT_SOURCE)
    np.testing.assert_array_equal(result["solvestats"]["expected"], [2, 2])

    table = tools.table()
    assert table.open("solved.cal")
    try:
        assert table.nrows() == 10
        times = table.getcol("TIME")
        antennas = table.getcol("ANTENNA1")
        gains = table.getcol("CPARAM").transpose(2, 1, 0)
        assert gains.shape == (10, 8, 2)
        assert not table.getcol("FLAG").any()
        for column in ("ANTENNA2", "FIELD_ID", "SPECTRAL_WINDOW_ID", "OBSERVATION_ID", "INTERVAL"):
            np.testing.assert_array_equal(table.getcol(column), np.zeros(10))
        np.testing.assert_array_equal(table.getcol("SCAN_NUMBER"), np.ones(10))
    finally:
        assert table.close()

    truth = json.loads((TRIAL / "manifest.json").read_text())["corruption"]["true_gains"]
    known = np.array(truth["re"]) + 1j * np.array(truth["im"])
    known *= np.exp(-1j * np.angle(known[:, :1, :]))
    unique_times = np.unique(times)
    assert unique_times.size == 2
    expected = known[np.searchsorted(unique_times, times), antennas, :]
    ratio = gains / expected[:, None, :]
    # A second faint source in the fixture is outside the explicit point model.
    assert np.max(np.abs(np.angle(ratio))) < 0.2
    assert np.max(np.abs(np.abs(ratio) - 1)) < 0.2


@pytest.mark.parametrize("extra", [{"combine": "scan"}, {"bandtype": "BPOLY"}, {"append": True}])
def test_bandpass_refuses_an_unavailable_msv4_mode_before_output(tmp_path, monkeypatch, extra):
    store = "ms_trial.ps.zarr"
    prepare_store(tmp_path, monkeypatch, store)
    with pytest.raises(tasks.TaskParameterError, match="outside the time-binned B") as failure:
        tasks.bandpass(vis=store, caltable="solved.cal", **(POINT_SOURCE | extra))
    assert failure.value.completion.parameter == "vis"
    assert not Path("solved.cal").exists()


def test_bandpass_refuses_a_moving_msv4_field_before_output(tmp_path, monkeypatch):
    store = "ms_trial_ephemeris.ps.zarr"
    prepare_store(tmp_path, monkeypatch, store)
    with pytest.raises(tasks.TaskParameterError, match="FIELD that follows an ephemeris") as failure:
        tasks.bandpass(vis=store, caltable="solved.cal", **POINT_SOURCE)
    assert failure.value.completion.parameter == "vis"
    assert not Path("solved.cal").exists()


def test_bandpass_ignores_nonfinite_msv4_padding_but_keeps_finite_zero(tmp_path):
    store = uncompressed_trial_msv4(tmp_path)
    weights, = store.glob("*/WEIGHT")
    layout = zarr_metadata(weights)
    assert layout["shape"] == [12, 10, 8, 4]
    assert [codec["name"] for codec in layout["codecs"]] == ["bytes"]
    chunk = weights / "c/0/0/0/0"
    values = np.fromfile(chunk, dtype="<f4").reshape(layout["shape"])
    assert np.isfinite(values[0]).all()

    def solve_with_leading_weights(name, weight):
        values[0] = weight
        values.tofile(chunk)
        output = tmp_path / f"{name}.cal"
        tasks.bandpass(vis=store, caltable=output, **POINT_SOURCE)
        reader = tools.table()
        assert reader.open(str(output))
        try:
            return {
                column: reader.getcol(column)
                for column in ("TIME", "ANTENNA1", "CPARAM", "FLAG", "SPECTRAL_WINDOW_ID")
            }
        finally:
            assert reader.close()

    absent = solve_with_leading_weights("nan", np.nan)
    infinite = solve_with_leading_weights("infinity", np.inf)
    zero = solve_with_leading_weights("zero", 0)
    assert np.unique(absent["TIME"]).size == 2
    for column in absent:
        np.testing.assert_array_equal(infinite[column], absent[column], err_msg=column)
    # A finite zero still establishes the first integration, even though it
    # contributes no weight to either solution.
    assert not np.array_equal(zero["TIME"], absent["TIME"])


@pytest.mark.parametrize("store", ["ms_trial.ms", "ms_trial.ps.zarr"])
def test_bandpass_unknown_reference_returns_the_selected_data_without_a_table(
    tmp_path, monkeypatch, store,
):
    prepare_store(tmp_path, monkeypatch, store)
    result = tasks.bandpass(vis=store, caltable="skipped.cal", **(POINT_SOURCE | {"refant": "MISSING"}))
    assert set(result) == {"apply_tables", "selectvis", "solve_tables"}
    assert len(result["solve_tables"]) == 0
    assert len(result["apply_tables"]) == 0
    selected = result["selectvis"]
    np.testing.assert_array_equal(selected["antennas"], np.arange(5))
    for column in ("field", "observation", "spw"):
        np.testing.assert_array_equal(selected[column], [0])
    np.testing.assert_array_equal(selected["scan"], [1])
    np.testing.assert_array_equal(selected["intents"], ["TARGET.ON_SOURCE"])
    assert not Path("skipped.cal").exists()


@pytest.mark.parametrize("role", ["TIME_CENTROID", "time.integration_time"])
def test_bandpass_refuses_missing_msv4_timing_before_output(tmp_path, monkeypatch, role):
    store = "ms_trial.ps.zarr"
    prepare_store(tmp_path, monkeypatch, store)
    dataset, = Path(store).glob("*/TIME_CENTROID")
    if role == "TIME_CENTROID":
        shutil.rmtree(dataset)
    else:
        coordinate = dataset.parent / "time"
        layout = zarr_metadata(coordinate)
        del layout["attributes"]["integration_time"]
        put_zarr_metadata(coordinate, layout)
    with pytest.raises(tasks.TaskParameterError, match=role) as failure:
        tasks.bandpass(vis=store, caltable="solved.cal", **POINT_SOURCE)
    assert failure.value.completion.parameter == "vis"
    assert not Path("solved.cal").exists()


def test_bandpass_float_only_msv2_keeps_the_legacy_diagnostic(tmp_path, monkeypatch):
    store = "ms_trial.ms"
    prepare_store(tmp_path, monkeypatch, store)
    table = tools.table()
    assert table.open(store, nomodify=False)
    try:
        descriptor = dict(table.getcoldesc("DATA"), valueType="float",
                          dataManagerType="StandardStMan", dataManagerGroup="FLOAT_DATA")
        assert table.addcols({"FLOAT_DATA": descriptor})
        assert table.putcol("FLOAT_DATA", table.getcol("DATA").real.copy(order="F"))
        assert table.removecols("DATA")
        assert "FLOAT_DATA" in table.colnames() and "DATA" not in table.colnames()
    finally:
        assert table.close()
    with pytest.raises(tasks.TaskExecutionError, match='column "DATA" does not exist in schema'):
        tasks.bandpass(vis=store, caltable="solved.cal", **POINT_SOURCE)
    assert not Path("solved.cal").exists()


@pytest.mark.parametrize(
    ("selectors", "expected_fields", "expected_scans", "expected_spws", "expected_rows"),
    [
        (dict(field="trial*", scan="1", spw="high_band*"), [0], [1], [1], 15),
        (dict(field="second*", scan="2", spw="1"), [1], [2], [1], 15),
        (dict(field="0", scan="2", spw="0", selectdata=False), [0], [1], [0], 15),
    ],
)
def test_bandpass_selects_field_scan_and_whole_spw_on_both_formats(
    tmp_path, monkeypatch, selectors, expected_fields, expected_scans, expected_spws, expected_rows,
):
    v2, v4 = prepare_multi_spw_stores(tmp_path, monkeypatch)
    outputs = {}
    for fmt, vis in [("msv2", v2), ("msv4", v4)]:
        table_path = f"{fmt}.bcal"
        result = tasks.bandpass(
            vis=vis, caltable=table_path, bandtype="B", combine="", solint="15s",
            smodel=[1.0, 0.0, 0.0, 0.0], refant="0", minblperant=2, **selectors,
        )
        np.testing.assert_array_equal(result["selectvis"]["field"], expected_fields)
        np.testing.assert_array_equal(result["selectvis"]["scan"], expected_scans)
        np.testing.assert_array_equal(result["selectvis"]["spw"], expected_spws)

        reader = tools.table()
        assert reader.open(table_path)
        try:
            assert reader.nrows() == expected_rows
            outputs[fmt] = {col: reader.getcol(col) for col in ("TIME", "FIELD_ID", "SCAN_NUMBER", "SPECTRAL_WINDOW_ID", "CPARAM", "FLAG")}
            assert outputs[fmt]["CPARAM"].shape == (2, 8, expected_rows)
        finally:
            assert reader.close()

        spw_table = tools.table()
        assert spw_table.open(f"{table_path}/SPECTRAL_WINDOW")
        try:
            assert list(spw_table.getcol("FLAG_ROW")) == [idx not in expected_spws for idx in range(2)]
        finally:
            assert spw_table.close()

    for col in ("FIELD_ID", "SCAN_NUMBER", "SPECTRAL_WINDOW_ID", "FLAG"):
        np.testing.assert_array_equal(outputs["msv4"][col], outputs["msv2"][col], err_msg=col)
    np.testing.assert_allclose(outputs["msv4"]["CPARAM"], outputs["msv2"]["CPARAM"], rtol=1e-6, atol=1e-6)


@pytest.mark.parametrize("store", ["ms_trial.ms", "ms_trial.ps.zarr"])
def test_bandpass_unknown_reference_preserves_selected_axes_without_output(tmp_path, monkeypatch, store):
    v2, v4 = prepare_multi_spw_stores(tmp_path, monkeypatch)
    vis = v2 if store.endswith(".ms") else v4
    result = tasks.bandpass(
        vis=vis, caltable="skipped.cal",
        **(POINT_SOURCE | {"refant": "MISSING", "field": "second*", "scan": "2", "spw": "1"}),
    )
    assert len(result["solve_tables"]) == 0
    np.testing.assert_array_equal(result["selectvis"]["field"], [1])
    np.testing.assert_array_equal(result["selectvis"]["scan"], [2])
    np.testing.assert_array_equal(result["selectvis"]["spw"], [1])
    assert not Path("skipped.cal").exists()


@pytest.mark.parametrize(
    ("selectors", "parameter"),
    [
        (dict(field="missing-field*"), "field"),
        (dict(scan="999"), "scan"),
        (dict(spw="99"), "spw"),
        (dict(spw="0:1~4"), "vis"),
        (dict(spw="(0)"), "vis"),
    ],
)
def test_bandpass_refuses_invalid_or_unavailable_msv4_selectors(tmp_path, monkeypatch, selectors, parameter):
    store = "ms_trial.ps.zarr"
    prepare_store(tmp_path, monkeypatch, store)
    with pytest.raises(tasks.TaskParameterError) as failure:
        tasks.bandpass(vis=store, caltable="solved.cal", **(POINT_SOURCE | selectors))
    assert failure.value.completion.parameter == parameter
    assert not Path("solved.cal").exists()


@pytest.mark.parametrize(("spw", "expected_spws"), [("0:1~4", [0]), ("(0)", [0, 1])])
def test_bandpass_falls_back_to_legacy_msv2_for_channels_and_parenthesized_spw(
    tmp_path, monkeypatch, spw, expected_spws,
):
    v2, _ = prepare_multi_spw_stores(tmp_path, monkeypatch)
    result = tasks.bandpass(
        vis=v2, caltable="fallback.bcal", **(POINT_SOURCE | dict(solint="15s", spw=spw)),
    )
    np.testing.assert_array_equal(result["selectvis"]["spw"], expected_spws)
    assert Path("fallback.bcal").is_dir()


@pytest.mark.parametrize("store", ["ms_trial.ms", "ms_trial.ps.zarr"])
def test_bandpass_skips_disjoint_selection_without_output_on_both_formats(
    tmp_path, monkeypatch, store,
):
    v2, v4 = prepare_multi_spw_stores(tmp_path, monkeypatch)
    vis = v2 if store.endswith(".ms") else v4
    result = tasks.bandpass(
        vis=vis, caltable="disjoint.bcal",
        **(POINT_SOURCE | dict(solint="15s", field="trial*", scan="2")),
    )
    assert set(result) == {"apply_tables", "selectvis", "solve_tables"}
    assert len(result["solve_tables"]) == 0
    assert len(result["apply_tables"]) == 0
    np.testing.assert_array_equal(result["selectvis"]["field"], [0, 1])
    np.testing.assert_array_equal(result["selectvis"]["scan"], [1, 2])
    np.testing.assert_array_equal(result["selectvis"]["spw"], [0, 1])
    assert not Path("disjoint.bcal").exists()
