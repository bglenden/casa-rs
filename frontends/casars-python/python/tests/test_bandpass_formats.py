# SPDX-License-Identifier: LGPL-3.0-or-later

import json
from pathlib import Path

import numpy as np
import pytest

from casars import tasks, tools
from test_gaincal_formats import TRIAL, prepare_store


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
