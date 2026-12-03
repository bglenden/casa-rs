# SPDX-License-Identifier: LGPL-3.0-or-later
"""Compare frame-changing observation transforms with CASA's spectral iterator."""

from contextlib import closing
import json

import numpy as np
import pytest

from casars import tasks
from test_msexplore_formats import trial_store
from test_tools_ms import pinned_casa
from test_tools_simulator import measures  # noqa: F401 -- pytest fixture


def _spectral_fixture(directory, table, frame_code, *, latest_first=False):
    source = trial_store(directory, "ms_trial.ms")
    with closing(table()) as reader:
        assert reader.open(str(source / "SPECTRAL_WINDOW"), nomodify=False)
        centres = 44e9 + 100e3 * np.arange(8, dtype=np.float64)
        for label in ("CHAN_WIDTH", "EFFECTIVE_BW", "RESOLUTION"):
            assert reader.putcell(label, 0, np.full(8, 100e3))
        assert reader.putcell("CHAN_FREQ", 0, centres)
        assert reader.putcell("REF_FREQUENCY", 0, centres[0])
        assert reader.putcell("TOTAL_BANDWIDTH", 0, 800e3)
        assert reader.putcell("MEAS_FREQ_REF", 0, frame_code)
        assert reader.close()
        assert reader.open(str(source), nomodify=False)
        times = reader.getcol("TIME")
        _, integrations = np.unique(times, return_inverse=True)
        # Earth rotation moves a 100 kHz channel measurably over this span.
        times = times + 1800.0 * integrations
        if latest_first:
            early, late = min(times), max(times)
            times = np.where(times == early, late, np.where(times == late, early, times))
        for label in ("TIME", "TIME_CENTROID"):
            assert reader.putcol(label, times)
        spectrum = np.array([4j, 4 + 2j, 10 - 10j, 14 + 2j, -2 + 8j, 12 + 16j, 40 - 2j, 32 + 8j])
        data = np.broadcast_to(spectrum[None, :, None], (4, 8, times.size)).astype(np.complex64)
        flags = np.zeros(data.shape, dtype=bool)
        flags[1, 3, :] = True
        weights = np.broadcast_to(np.array([2, 4, 5, 7], dtype=np.float32)[:, None], (4, times.size))
        assert reader.putcol("DATA", data)
        assert reader.putcol("FLAG", flags)
        assert reader.putcol("FLAG_ROW", np.zeros(times.size, dtype=bool))
        assert reader.putcol("WEIGHT", np.ascontiguousarray(weights))
        assert reader.putcol("SIGMA", np.reciprocal(np.sqrt(weights)))
    return source


def _read_columns(path, table, labels):
    with closing(table()) as reader:
        assert reader.open(str(path))
        return {label: reader.getcol(label) for label in labels}


def _read_ordered_main(path, table):
    columns = _read_columns(path, table, ("TIME", "ANTENNA1", "ANTENNA2", "UVW", "DATA", "FLAG", "WEIGHT"))
    order = np.lexsort((columns["ANTENNA2"], columns["ANTENNA1"], columns["TIME"]))
    return {name: values[..., order] for name, values in columns.items()}


@pytest.mark.usefixtures("measures")
@pytest.mark.parametrize("in_code,outframe,frame_code,observer", [
    (5, "BARY", 3, "BARY"),
    (5, "LSRK", 1, "lsrk"),
    (3, "TOPO", 5, "TOPO"),
])
@pytest.mark.parametrize("informat,outformat", [
    ("msv2", "msv2"), ("msv2", "msv4"), ("msv4", "msv2"), ("msv4", "msv4"),
])
def test_fixed_field_frame_change_matches_casa(
    tmp_path, informat, outformat, in_code, outframe, frame_code, observer,
):
    casa = pinned_casa()
    casatasks = pytest.importorskip("casatasks")
    source = _spectral_fixture(tmp_path, casa.table, in_code)
    reference = tmp_path / "reference.ms"
    parameters = dict(
        datacolumn="data", regridms=True, outframe=outframe, mode="channel",
        start=1, nchan=5, width=1, interpolation="linear",
    )
    casatasks.mstransform(vis=str(source), outputvis=str(reference), **parameters)

    if informat == "msv4":
        v4 = tmp_path / "input.ps.zarr"
        result = tasks.msconvert(vis=source, outputvis=v4, outformat="msv4")
        assert result.successful, result.describe()
        source = v4
    suffix = ".ps.zarr" if outformat == "msv4" else ".ms"
    product = tmp_path / f"native{suffix}"
    tasks.mstransform(vis=source, outputvis=product, outformat=outformat, **parameters)
    if outformat == "msv4":
        frequency = next(product.glob("*/frequency/zarr.json"))
        attributes = json.loads(frequency.read_text())["attributes"]
        assert attributes["observer"] == observer
        assert attributes["reference_frequency"]["attrs"]["observer"] == observer
        reopened = tmp_path / "reopened.ms"
        result = tasks.msconvert(vis=product, outputvis=reopened, outformat="msv2")
        assert result.successful, result.describe()
        product = reopened

    labels = ("CHAN_FREQ", "CHAN_WIDTH", "MEAS_FREQ_REF", "REF_FREQUENCY")
    expected_window = _read_columns(reference / "SPECTRAL_WINDOW", casa.table, labels)
    actual_window = _read_columns(product / "SPECTRAL_WINDOW", casa.table, labels)
    assert expected_window["MEAS_FREQ_REF"].tolist() == [frame_code]
    np.testing.assert_array_equal(actual_window["MEAS_FREQ_REF"], expected_window["MEAS_FREQ_REF"])
    assert abs(expected_window["REF_FREQUENCY"][0] - (44e9 + 100e3)) > 100e3
    for label in ("CHAN_FREQ", "CHAN_WIDTH", "REF_FREQUENCY"):
        np.testing.assert_allclose(actual_window[label], expected_window[label], atol=0.05, rtol=0,
                                   err_msg=label)

    expected = _read_ordered_main(reference, casa.table)
    actual = _read_ordered_main(product, casa.table)
    assert expected["DATA"].shape == (4, 5, 120)
    drift = np.max(np.abs(expected["DATA"][0, :, 0] - expected["DATA"][0, :, -1]))
    if in_code == 5:  # The input topocentric frame moves with each integration.
        assert drift > 2
    else:  # The output topocentric frame is anchored at one time.
        assert drift < 1e-4
    assert np.any(expected["FLAG"][1])
    assert np.any(~expected["FLAG"][1])
    for label in ("ANTENNA1", "ANTENNA2", "FLAG"):
        np.testing.assert_array_equal(actual[label], expected[label], err_msg=label)
    np.testing.assert_allclose(actual["TIME"], expected["TIME"], atol=2e-6, rtol=0)
    np.testing.assert_allclose(actual["UVW"], expected["UVW"], atol=1e-8, rtol=0)
    np.testing.assert_allclose(actual["WEIGHT"], expected["WEIGHT"], atol=1e-5, rtol=0)
    valid = ~expected["FLAG"]
    error = np.linalg.norm((actual["DATA"] - expected["DATA"])[valid])
    assert error / np.linalg.norm(expected["DATA"][valid]) < 2e-5


@pytest.mark.usefixtures("measures")
@pytest.mark.parametrize("informat,initial", [
    ("msv2", "latest_first"), ("msv2", "first_flagged"), ("msv4", "first_flagged"),
    ("msv2", "first_selection_flagged"), ("msv4", "first_selection_flagged"),
])
def test_fixed_field_frame_change_uses_first_selected_integration(tmp_path, informat, initial):
    casa = pinned_casa()
    casatasks = pytest.importorskip("casatasks")
    reorder = initial == "latest_first"
    flagged_slice = initial == "first_selection_flagged"
    source = _spectral_fixture(tmp_path, casa.table, 5, latest_first=reorder)
    with closing(casa.table()) as reader:
        assert reader.open(str(source), nomodify=False)
        times = reader.getcol("TIME")
        if reorder:
            assert times[0] == max(times) and max(times) - min(times) > 5 * 3600
        else:
            first = times == min(times)
            flags = reader.getcol("FLAG")
            flags[:, :, first] = True
            if flagged_slice:
                flags[:, 7, first] = False
            assert reader.putcol("FLAG", flags)
            assert reader.putcol("FLAG_ROW", first & (not flagged_slice))
    parameters = dict(
        datacolumn="data", regridms=True, outframe="BARY", mode="channel",
        nchan=4 if flagged_slice else 5, start=1, keepflags=reorder,
    )
    if flagged_slice:
        parameters["spw"] = "0:1~5"
    expected = tmp_path / "reference.ms"
    actual = tmp_path / "native.ps.zarr"
    casatasks.mstransform(vis=str(source), outputvis=str(expected), **parameters)
    if informat == "msv4":
        converted = tmp_path / "input.ps.zarr"
        tasks.msconvert(vis=source, outputvis=converted, outformat="msv4")
        source = converted
    reopened = tmp_path / "reopened.ms"
    tasks.mstransform(vis=source, outputvis=actual, outformat="msv4", **parameters)
    tasks.msconvert(vis=actual, outputvis=reopened, outformat="msv2")
    expected_freq = _read_columns(expected / "SPECTRAL_WINDOW", casa.table, ("CHAN_FREQ",))
    actual_freq = _read_columns(reopened / "SPECTRAL_WINDOW", casa.table, ("CHAN_FREQ",))
    np.testing.assert_allclose(actual_freq["CHAN_FREQ"], expected_freq["CHAN_FREQ"], atol=0.05, rtol=0)
    expected_times = _read_columns(expected, casa.table, ("TIME",))["TIME"]
    actual_times = _read_columns(reopened, casa.table, ("TIME",))["TIME"]
    assert expected_times.size == (110 if initial == "first_flagged" else 120)
    np.testing.assert_allclose(np.sort(actual_times), np.sort(expected_times), atol=2e-6, rtol=0)


@pytest.mark.usefixtures("measures")
def test_fixed_field_frame_change_scales_weights_for_new_channel_width(tmp_path):
    casa = pinned_casa()
    casatasks = pytest.importorskip("casatasks")
    source = _spectral_fixture(tmp_path, casa.table, 5)
    msv4 = tmp_path / "input.ps.zarr"
    tasks.msconvert(vis=source, outputvis=msv4, outformat="msv4")
    expected, actual = tmp_path / "reference.ms", tmp_path / "native.ms"
    parameters = dict(
        datacolumn="data", regridms=True, outframe="BARY", mode="frequency",
        start="43999370000Hz", width="150000Hz", nchan=4, interpolation="linear",
    )
    casatasks.mstransform(vis=str(source), outputvis=str(expected), **parameters)
    tasks.mstransform(vis=msv4, outputvis=actual, **parameters)
    casa_weights = _read_ordered_main(expected, casa.table)["WEIGHT"]
    native_weights = _read_ordered_main(actual, casa.table)["WEIGHT"]
    # Input corr 0 has weight 2. A 150 kHz output channel carries about
    # 1.5 times the weight of its Doppler-converted 100 kHz input channel.
    np.testing.assert_allclose(casa_weights[0], 3.0, atol=1e-3, rtol=0)
    np.testing.assert_allclose(native_weights, casa_weights, atol=1e-5, rtol=0)
