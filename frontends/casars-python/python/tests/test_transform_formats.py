# SPDX-License-Identifier: LGPL-3.0-or-later
"""Exercise split, mstransform, hanningsmooth, and concat across MS format pairings."""

from contextlib import closing
from datetime import datetime, timedelta, timezone
import json
from pathlib import Path
from shutil import copytree

import numpy as np
import pytest

from casars import tasks
from casars.tools import ms, msmetadata, table
from _ms_fixtures import FIXTURES, read_columns, trial_store



FIRST_TIME = 4_895_231_290.733246


def _planted_input(directory: Path, *, time_shift: float = 0.0, offset: complex = 0j) -> Path:
    directory.mkdir(exist_ok=True)
    path = trial_store(directory, "ms_trial.ms")
    with closing(table()) as tb:
        assert tb.open(str(path), nomodify=False)
        if time_shift:
            for column in ("TIME", "TIME_CENTROID"):
                assert tb.putcol(column, tb.getcol(column) + time_shift)
        # Rows 0 and 10 are two acquisitions of baseline W08–W16 separated
        # by 10 seconds. Nonlinear spectra distinguish binning and smoothing.
        for row, spectrum, weight in (
            (0, [4j, 4 + 2j, 10 - 10j, 14 + 2j, -2 + 8j, 12 + 16j, 40 - 2j, 32 + 8j], 2.),
            (10, [8 - 2j, 12 + 10j, 34 - 2j, 6 - 6j, 20 + 2j, -4 - 2j, 10 + 14j, 16 - 2j], 6.),
        ):
            data, flags, weights, sigmas = (
                tb.getcell(column, row) for column in ("DATA", "FLAG", "WEIGHT", "SIGMA")
            )
            data[0] = np.array(spectrum) + offset
            flags[0] = False
            weights[0] = weight
            sigmas[0] = 1. / np.sqrt(weight)
            if row == 0:
                # Corr 1 has one partially flagged bin and one fully flagged bin.
                data[1, 1:5] = [999 - 999j, 7 + 9j, 123 + 456j, 789 - 321j]
                flags[1, 1:5] = [True, False, True, True]
                weights[1] = 4.
                sigmas[1] = 0.5
            for column, value in (
                ("DATA", data), ("FLAG", flags), ("WEIGHT", weights), ("SIGMA", sigmas),
            ):
                assert tb.putcell(column, row, value)
    return path


def _to_msv4(path: Path) -> Path:
    output = path.with_suffix(".ps.zarr")
    tasks.msconvert(vis=str(path), outputvis=str(output), outformat="msv4")
    return output


def _baseline(path: Path):
    with closing(ms()) as reader:
        assert reader.open(str(path))
        values = reader.getdata(["antenna1", "antenna2", "time", "data", "flag", "weight"])
    with closing(msmetadata()) as metadata:
        assert metadata.open(str(path))
        names = np.asarray(metadata.antennanames())
    # The converter can renumber antenna IDs and add station suffixes.
    left = np.isin(names[values["antenna1"]], ["W08", "W08_W08"])
    right = np.isin(names[values["antenna2"]], ["W16", "W16_W16"])
    rows = np.flatnonzero(left & right)
    ordered = rows[np.argsort(values["time"][rows])]
    return {name: values[name][..., ordered] for name in ("time", "data", "flag", "weight")}


def _msv4_channel_weights(path: Path, work: Path, channels: int) -> np.ndarray:
    work.mkdir(exist_ok=True)
    values = []
    for channel in range(channels):
        exported = work / f"ch_{channel}.ms"
        tasks.split(vis=str(path), outputvis=str(exported), spw=f"0:{channel}", datacolumn="data", outformat="msv2")
        values.append(_baseline(exported)["weight"][0, 0])
    return np.asarray(values, dtype=np.float64)


@pytest.mark.parametrize("informat", ("msv2", "msv4"))
@pytest.mark.parametrize("outformat", ("msv2", "msv4"))
def test_split_absolute_seconds_select_one_integration(tmp_path, informat, outformat):
    source = trial_store(tmp_path, "ms_trial.ms" if informat == "msv2" else "ms_trial.ps.zarr")
    output = tmp_path / ("selected.ms" if outformat == "msv2" else "selected.ps.zarr")
    # Only MSv2 to MSv2 can express the time range as a TaQL predicate.
    tasks.split(
        vis=source, outputvis=output, datacolumn="data", outformat=outformat,
        timerange=f"{FIRST_TIME + 9}~{FIRST_TIME + 11}",
    )
    np.testing.assert_allclose(_baseline(output)["time"], [FIRST_TIME + 10], rtol=0, atol=2e-6)


@pytest.mark.parametrize("informat", ("msv2", "msv4"))
@pytest.mark.parametrize("outformat", ("msv2", "msv4"))
def test_split_all_four_format_pairings(tmp_path, informat, outformat):
    src = _planted_input(tmp_path / "split_input")
    if informat == "msv4":
        src = _to_msv4(src)
    out = tmp_path / f"split_out_{informat}_{outformat}.{'ms' if outformat == 'msv2' else 'ps.zarr'}"
    tasks.split(
        vis=str(src),
        outputvis=str(out),
        datacolumn="data",
        spw="0:1~4",
        width=2,
        keepflags=True,
        outformat=outformat,
    )
    assert out.exists()
    summary = tasks.flagdata(vis=str(out), mode="summary", spwchan=True)
    # 120 rows * 2 averaged channels * 4 correlations = 960 samples.
    assert summary["total"] == 960
    assert len(summary["spw:channel"]) == 2
    if outformat == "msv4":
        assert (out / "zarr.json").is_file()
    else:
        assert (out / "table.dat").is_file()

    baseline = _baseline(out)
    np.testing.assert_allclose(baseline["time"][:2], FIRST_TIME + np.array([0., 10.]),
                               rtol=0, atol=2e-6)
    # The first correlation averages channels (1, 2) and (3, 4) in each row.
    np.testing.assert_array_equal(baseline["data"][0, :, :2], [[7 - 4j, 23 + 4j], [6 + 5j, 13 - 2j]])
    np.testing.assert_array_equal(baseline["flag"][0, :, :2], np.zeros((2, 2), dtype=bool))
    np.testing.assert_allclose(baseline["weight"][0, :2], [4., 12.], rtol=2e-7)
    # The flagged outlier cannot contribute to a bin with one valid sample.
    np.testing.assert_array_equal(baseline["data"][1, 0, 0], 7 + 9j)
    np.testing.assert_array_equal(baseline["flag"][1, :, 0], [False, True])


def test_mstransform_scalar_noise_does_not_mask_channel_averages(tmp_path):
    source = _planted_input(tmp_path / "scalar")
    with closing(table()) as tb:
        assert tb.open(str(source), nomodify=False)
        data, flags, sigma = (tb.getcell(name, 0) for name in ("DATA", "FLAG", "SIGMA"))
        data[3, 1:5] = [2 + 2j, 4 + 8j, 6 + 4j, 8 + 12j]
        flags[3, 1:5] = [False, False, True, False]
        sigma[3] = 0
        for name, values in (("DATA", data), ("FLAG", flags), ("SIGMA", sigma)):
            assert tb.putcell(name, 0, values)

    output = tmp_path / "averaged.ms"
    tasks.mstransform(
        vis=source, outputvis=output, datacolumn="data", correlation="XY,YY",
        spw="0:1~4", chanaverage=True, chanbin=2,
    )
    result = read_columns(output, ("DATA", "FLAG", "WEIGHT", "SIGMA"))
    # XY keeps both flagged samples in its second bin. YY has zero inverse
    # variance but still averages the unflagged samples without spectra.
    np.testing.assert_array_equal(result["DATA"][..., 0], [[7 + 9j, 456 + 67.5j], [3 + 5j, 8 + 12j]])
    np.testing.assert_array_equal(result["FLAG"][..., 0], [[False, True], [False, False]])
    np.testing.assert_array_equal(result["WEIGHT"][:, 0], [4, 0])
    np.testing.assert_array_equal(result["SIGMA"][:, 0], [0.5, -1])


@pytest.mark.parametrize(
    ("width", "sign", "sampled", "nominal", "spans"),
    [
        (4, 1, [44197, 44739], [44202, 44734], [532, 532]),
        (4, -1, [44739, 44197], [44734, 44202], [-532, -532]),
        (2, 1, [44064, 44330, 44606, 44872], [44064, 44330, 44606, 44872], [256, 276, 276, 256]),
    ],
)
def test_split_gapped_channel_bandwidth(tmp_path, width, sign, sampled, nominal, spans):
    source = trial_store(tmp_path, "ms_trial.ms")
    centres = np.array([44000, 44128, 44256, 44404, 44532, 44680, 44808, 44936]) * 1e6
    with closing(table()) as tb:
        assert tb.open(str(source / "SPECTRAL_WINDOW"), nomodify=False)
        assert tb.putcell("CHAN_FREQ", 0, centres[::sign].copy())
        assert tb.putcell("CHAN_WIDTH", 0, np.full(8, sign * 128e6))

    # CASA 6.7.6.14 includes gaps in each span. MSv4 counts only the
    # sampled bandwidth, even when the averaged data return to MSv2.
    native = tmp_path / "native.ms"
    store = tmp_path / "averaged.ps.zarr"
    exported = tmp_path / "exported.ms"
    tasks.split(vis=source, outputvis=native, spw="0", width=width, datacolumn="data")
    tasks.split(vis=source, outputvis=store, spw="0", width=width, datacolumn="data", outformat="msv4")
    tasks.split(vis=store, outputvis=exported, width=1, datacolumn="data")

    for path, freqs, widths in (
        (native, nominal, spans),
        (exported, sampled, [sign * width * 128] * len(sampled)),
    ):
        spw = read_columns(path / "SPECTRAL_WINDOW", [
            "CHAN_FREQ", "CHAN_WIDTH", "TOTAL_BANDWIDTH", "REF_FREQUENCY",
        ])
        np.testing.assert_array_equal(spw["CHAN_FREQ"][:, 0], np.array(freqs) * 1e6)
        np.testing.assert_array_equal(spw["CHAN_WIDTH"][:, 0], np.array(widths) * 1e6)
        assert spw["TOTAL_BANDWIDTH"][0] == sum(abs(w) for w in widths) * 1e6
        assert spw["REF_FREQUENCY"][0] == min(nominal) * 1e6


@pytest.mark.parametrize(("spw", "reference_hz"), [("1:57~62", 84368429999.9), ("1:0~6", 86102804999.9)])
def test_split_msv4_descending_band_reference(tmp_path, spw, reference_hz):
    source = trial_store(tmp_path, "mssel_test_small.ms", fixtures=FIXTURES)
    output = tmp_path / "selected.ps.zarr"
    tasks.split(vis=source, outputvis=output, spw=spw, width=2, datacolumn="data", outformat="msv4")

    # CASA 6.7.6.14 sets the reference at the low end of this descending
    # window, including channel 6 even when its short bin is then dropped.
    with closing(msmetadata()) as metadata:
        assert metadata.open(str(output))
        np.testing.assert_array_equal(metadata.chanwidths(0, "MHz"), [-62.5] * 3)
        assert metadata.reffreq(0) == {
            "m0": {"unit": "Hz", "value": reference_hz}, "refer": "TOPO", "type": "frequency",
        }


@pytest.mark.parametrize("informat", ("msv2", "msv4"))
@pytest.mark.parametrize("outformat", ("msv2", "msv4"))
def test_mstransform_all_four_format_pairings(tmp_path, informat, outformat):
    src = _planted_input(tmp_path / "xform_input")
    if informat == "msv4":
        src = _to_msv4(src)
    out = tmp_path / f"xform_out_{informat}_{outformat}.{'ms' if outformat == 'msv2' else 'ps.zarr'}"
    tasks.mstransform(
        vis=str(src),
        outputvis=str(out),
        datacolumn="data",
        chanaverage=True,
        chanbin=2,
        timeaverage=True,
        timebin="20s",
        hanning=True,
        outformat=outformat,
    )
    assert out.exists()
    md = msmetadata()
    assert md.open(str(out))
    try:
        assert md.nchan(0) == 4
        assert len(md.timesforscans(md.scannumbers())) == 7
    finally:
        md.done()
    summary = tasks.flagdata(vis=str(out), mode="summary")
    assert summary["total"] > 0

    baseline = _baseline(out)
    # The first 20-second bin contains both planted integrations. Two channels
    # per bin give 2 * (2 + 6) inverse variance before the Hanning window.
    kernel = np.array([1., 2., 1.]) / 4.
    channel_and_time_means = np.array([8 + 3.75j, 18 - 4j, 7.25 + 3j, 18.75 + 5.25j])
    expected = np.convolve(channel_and_time_means, kernel, mode="valid")
    np.testing.assert_allclose(baseline["data"][0, 1:-1, 0], expected, rtol=0, atol=2e-7)
    np.testing.assert_array_equal(baseline["flag"][0, :, 0], [True, False, False, True])
    interior = 16. / np.sum(kernel ** 2)
    if outformat == "msv4":
        # Under #3358, raw ms.getdata returns the full-window mean of channel weights.
        expected_weights = np.array([16., interior, interior, 16.])
        np.testing.assert_allclose(
            _msv4_channel_weights(out, tmp_path / "mt_chan_weights", 4), expected_weights, rtol=2e-7
        )
        np.testing.assert_allclose(baseline["weight"][0, 0], expected_weights.mean(), rtol=2e-7)
    else:
        np.testing.assert_allclose(baseline["weight"][0, 0], interior, rtol=2e-7)


def test_hanningsmooth_preserves_selected_msv2_antenna_ids(tmp_path):
    source = trial_store(tmp_path, "ms_trial.ms")
    output = tmp_path / "selected.ms"
    tasks.hanningsmooth(vis=source, outputvis=output, datacolumn="data", antenna="W32&W40")
    # This baseline would be numbered 0 and 1 if the subset were reindexed.
    rows = read_columns(output, ["ANTENNA1", "ANTENNA2"])
    np.testing.assert_array_equal(rows["ANTENNA1"], [3] * 12)
    np.testing.assert_array_equal(rows["ANTENNA2"], [4] * 12)


@pytest.mark.parametrize("informat", ("msv2", "msv4"))
@pytest.mark.parametrize("outformat", ("msv2", "msv4"))
@pytest.mark.parametrize("smooth_spw", ([0], "7~9"))
def test_hanningsmooth_selected_spectrum(tmp_path, informat, outformat, smooth_spw):
    source = _planted_input(tmp_path / "hanning_input")
    with closing(table()) as tb:
        assert tb.open(str(source), nomodify=False)
        flags = tb.getcell("FLAG", 0)
        flags[0, 3] = True
        assert tb.putcell("FLAG", 0, flags)
    if informat == "msv4":
        source = _to_msv4(source)
    output = tmp_path / ("hanning.ms" if outformat == "msv2" else "hanning.ps.zarr")
    assert tasks.hanningsmooth(
        vis=source, outputvis=output, spw="0:1~6",
        smooth_spw=smooth_spw, datacolumn="data", outformat=outformat,
    ) is None
    assert (output / ("table.dat" if outformat == "msv2" else "zarr.json")).is_file()

    baseline = _baseline(output)
    np.testing.assert_allclose(baseline["time"][0], FIRST_TIME, rtol=0, atol=2e-6)
    if smooth_spw == [0]:
        # Take one quarter of each neighbor and half of the center, even
        # when the center or either neighbor is flagged. Flag the edges
        # of the channel selection and the three outputs that span input 3.
        values = [4 + 2j, 9.5 - 4j, 9 + 0.5j, 5.5 + 8.5j, 15.5 + 9.5j, 40 - 2j]
        flags = [True, True, True, True, False, True]
    else:
        # The selected window is outside the requested smoothing range.
        values = [4 + 2j, 10 - 10j, 14 + 2j, -2 + 8j, 12 + 16j, 40 - 2j]
        flags = [False, False, True, False, False, False]
    np.testing.assert_array_equal(baseline["data"][0, :, 0], values)
    np.testing.assert_array_equal(baseline["flag"][0, :, 0], flags)


@pytest.mark.parametrize("channels", (1, 2))
def test_hanningsmooth_flags_short_selected_spectra(tmp_path, channels):
    source = _planted_input(tmp_path / "short_hanning_input")
    output = tmp_path / "short_hanning.ps.zarr"
    tasks.hanningsmooth(
        vis=source, outputvis=output, spw=f"0:1~{channels}",
        datacolumn="data", outformat="msv4",
    )

    baseline = _baseline(output)
    # CASA retains the acquired edge values and flags every selected sample
    # when the selection has no interior channel for a three-tap kernel.
    np.testing.assert_array_equal(baseline["data"][0, :, 0], [4 + 2j, 10 - 10j][:channels])
    np.testing.assert_array_equal(baseline["flag"][:, :, 0], np.ones((4, channels), dtype=bool))


@pytest.mark.parametrize("selector", [4.5, [3, 4.5], [3, "bad"], ["3", "4"], None])
def test_hanningsmooth_rejects_invalid_window_type_before_writing(tmp_path, selector):
    source = _planted_input(tmp_path / "invalid_hanning_input")
    output = tmp_path / "invalid_hanning.ms"
    with pytest.raises(AssertionError, match="smooth_spw") as exc:
        tasks.hanningsmooth(vis=source, outputvis=output, smooth_spw=selector)
    messages = (
        ["null value not allowed"] * 4 if selector is None
        else [f"must be of {kind} type" for kind in ("cStr", "cInt", "cIntVec")]
    )
    assert str(exc.value) == str({"smooth_spw": messages})
    assert not output.exists()


@pytest.mark.parametrize("selector", ["1~0", "6~8,bad", "6,,,8", "6, ,8"])
def test_hanningsmooth_rejects_invalid_window_range_before_writing(tmp_path, selector):
    source = _planted_input(tmp_path / "invalid_hanning_input")
    output = tmp_path / "invalid_hanning.ms"
    with pytest.raises(ValueError, match="smooth_spw"):
        tasks.hanningsmooth(vis=source, outputvis=output, smooth_spw=selector)
    assert not output.exists()


@pytest.mark.parametrize(("column", "input_format", "edge", "center"), [
    ("data", "msv2", 1., 8. / 3.),
    ("data", "msv4", 9., 24.),
    ("model", "msv2", 1., 8. / 3.),
    ("model", "msv4", 1., 8. / 3.),
])
def test_hanningsmooth_obeys_visibility_column_noise_rules(tmp_path, column, input_format, edge, center):
    v2 = _planted_input(tmp_path / "hanning_noise_input")
    if column == "model":
        tasks.clearcal(vis=v2, addmodel=True)
    with closing(table()) as writer:
        assert writer.open(str(v2), nomodify=False)
        assert writer.putcell("WEIGHT", 0, np.full(4, 9.))
        assert writer.putcell("SIGMA", 0, np.ones(4))
    source = v2 if input_format == "msv2" else _to_msv4(v2)
    output = tmp_path / "hanning_noise_output.ps.zarr"
    tasks.hanningsmooth(
        vis=source, outputvis=output, spw="0:0~2", datacolumn=column, outformat="msv4",
    )
    baseline = _baseline(output)
    # The only unflagged output is the center of the three selected channels.
    # Its inverse variance is the source weight divided by 1/16 + 1/4 + 1/16.
    np.testing.assert_array_equal(baseline["flag"][0, :, 0], [True, False, True])
    expected_weights = np.array([edge, center, edge])
    np.testing.assert_allclose(
        _msv4_channel_weights(output, tmp_path / "hanning_noise_chan_weights", 3),
        expected_weights,
        rtol=2e-6,
    )
    assert baseline["weight"][0, 0] == pytest.approx(expected_weights.mean())


def test_hanningsmooth_zero_weight_does_not_flag_a_finite_visibility(tmp_path):
    v2 = _planted_input(tmp_path / "hanning_zero_weight_input")
    tasks.clearcal(vis=v2)
    with closing(table()) as writer:
        assert writer.open(str(v2), nomodify=False)
        assert writer.addcols({
            "WEIGHT_SPECTRUM": {"valueType": "float", "ndim": 2, "shape": np.array([4, 8], dtype=np.int32)},
        })
        weights = np.ones((4, 8, writer.nrows()), dtype=np.float32)
        weights[0, 1, 0] = 0.
        assert writer.putcol("WEIGHT_SPECTRUM", weights)
    output = tmp_path / "hanning_zero_weight_output.ps.zarr"
    tasks.hanningsmooth(
        vis=v2, outputvis=output, spw="0:0~2", datacolumn="corrected", outformat="msv4",
    )
    baseline = _baseline(output)
    # Plain smoothing uses the flagged mask independently of the noise weights.
    # The zero-weight center retains its half contribution to the visibility.
    np.testing.assert_array_equal(baseline["data"][0, :, 0], [4j, 4.5 - 0.5j, 10 - 10j])
    np.testing.assert_array_equal(baseline["flag"][0, :, 0], [True, False, True])
    # Only the two nonzero weights enter the squared-kernel variance sum.
    expected_weights = np.array([1., 8., 1.])
    np.testing.assert_allclose(
        _msv4_channel_weights(output, tmp_path / "hanning_zero_chan_weights", 3),
        expected_weights,
        rtol=2e-6,
    )
    assert baseline["weight"][0, 0] == pytest.approx(expected_weights.mean())


def test_hanningsmooth_all_preserves_distinct_visibilities_with_shared_roles(tmp_path):
    source = _planted_input(tmp_path / "hanning_shared_groups_input")
    tasks.clearcal(vis=source)
    with closing(table()) as writer:
        assert writer.open(str(source), nomodify=False)
        corrected = writer.getcell("CORRECTED_DATA", 0)
        corrected[0, :3] = [0j, 4 + 4j, 20 + 8j]
        assert writer.putcell("CORRECTED_DATA", 0, corrected)
    output = tmp_path / "hanning_shared_groups_output.ps.zarr"
    tasks.hanningsmooth(vis=source, outputvis=output, spw="0:0~2", outformat="msv4")

    corrected = tmp_path / "hanning_readback_corrected.ps.zarr"
    tasks.split(vis=output, outputvis=corrected, datacolumn="corrected", outformat="msv4")
    for dataset, values in (
        (output, [4j, 4.5 - 0.5j, 10 - 10j]),
        (corrected, [0j, 7 + 4j, 20 + 8j]),
    ):
        baseline = _baseline(dataset)
        np.testing.assert_array_equal(baseline["data"][0, :, 0], values)
        np.testing.assert_array_equal(baseline["flag"][0, :, 0], [True, False, True])


def test_hanningsmooth_refuses_a_group_missing_from_one_window(tmp_path):
    v2 = _planted_input(tmp_path / "hanning_partial_group_input")
    tasks.clearcal(vis=v2)
    v4 = _to_msv4(v2)
    source = next(v4.glob("*/frequency/zarr.json")).parents[1]
    other = v4 / "window_without_corrected"
    copytree(source, other)
    axis = other / "frequency" / "zarr.json"
    metadata = json.loads(axis.read_text())
    metadata["attributes"]["spectral_window_name"] = "other_window"
    axis.write_text(json.dumps(metadata))
    group_meta = other / "zarr.json"
    metadata = json.loads(group_meta.read_text())
    del metadata["attributes"]["data_groups"]["corrected"]
    group_meta.write_text(json.dumps(metadata))

    with closing(msmetadata()) as reader:
        assert reader.open(str(v4))
        assert reader.nspw() == 2
    refused = tmp_path / "hanning_partial_group_output.ps.zarr"
    with pytest.raises(tasks.TaskParameterError) as error:
        tasks.hanningsmooth(vis=v4, outputvis=refused, datacolumn="all", outformat="msv4")
    assert error.value.completion.parameter == "datacolumn"
    assert not refused.exists()


@pytest.mark.parametrize("informat", ("msv2", "msv4"))
@pytest.mark.parametrize("outformat", ("msv2", "msv4"))
@pytest.mark.parametrize("axis", ("frequency", "radio_velocity"))
def test_mstransform_regrids_fractional_channels(tmp_path, informat, outformat, axis):
    src = _planted_input(tmp_path / "regrid_input")
    if informat == "msv4":
        src = _to_msv4(src)
    suffix = ".ms" if outformat == "msv2" else ".ps.zarr"
    out = tmp_path / f"regridded{suffix}"
    if axis == "radio_velocity":
        # With a 44 GHz rest frequency, these velocity increments map
        # to a half-channel offset and 128 MHz steps in the radio convention.
        speed_of_light = 299_792_458.
        grid = dict(
            mode="velocity",
            veltype="radio",
            restfreq="44GHz",
            start=f"{-speed_of_light * 64e6 / 44e9}m/s",
            width=f"{-speed_of_light * 128e6 / 44e9}m/s",
        )
    else:
        grid = dict(mode="frequency", start="44.064GHz", width="128MHz")
    tasks.mstransform(
        vis=src,
        outputvis=out,
        datacolumn="data",
        regridms=True,
        nchan=4,
        interpolation="linear",
        outformat=outformat,
        **grid,
    )

    # The new channel centres straddle pairs of input channels on the
    # 44 GHz, 128 MHz input grid. The complex numbers below are averages
    # of the two planted neighbours and agree with CASA 6.7.6.14.
    with closing(msmetadata()) as metadata:
        assert metadata.open(str(out))
        np.testing.assert_allclose(
            metadata.chanfreqs(0), [44.064e9, 44.192e9, 44.320e9, 44.448e9],
            rtol=0, atol=1e-4,
        )
        np.testing.assert_allclose(
            metadata.chanwidths(0), [128e6] * 4, rtol=0, atol=1e-4,
        )
        reference = metadata.reffreq(0)
        assert reference["refer"] == "LSRK"
        assert reference["m0"]["value"] == pytest.approx(44.064e9, abs=1e-4, rel=0)
    baseline = _baseline(out)
    np.testing.assert_array_equal(
        baseline["data"][0, :, :2],
        [[2 + 3j, 10 + 4j], [7 - 4j, 23 + 4j], [12 - 4j, 20 - 4j], [6 + 5j, 13 - 2j]],
    )
    np.testing.assert_array_equal(baseline["flag"][0, :, :2], False)
    np.testing.assert_array_equal(baseline["flag"][1, 1:, 0], True)
    np.testing.assert_allclose(baseline["weight"][0, :2], [2., 6.], rtol=2e-7)


def test_msv4_regridding_preaverages_the_partial_last_bin(tmp_path):
    v4 = _to_msv4(_planted_input(tmp_path / "preaverage_input"))
    out = tmp_path / "preaveraged.ps.zarr"
    tasks.mstransform(
        vis=v4,
        outputvis=out,
        datacolumn="data",
        spw="0:0~6",
        regridms=True,
        preaverage=True,
        mode="frequency",
        start="44.256GHz",
        width="384MHz",
        nchan=2,
        outformat="msv4",
    )
    # The seven selected channels preaverage into bins of sizes 3, 3, 1.
    # The second output is halfway between the last two bin centres.
    baseline = _baseline(out)
    np.testing.assert_allclose(
        baseline["data"][0, :, 0], [52. / 9. + 2j, 24. + (10. / 3.) * 1j], rtol=2e-7,
    )
    np.testing.assert_array_equal(baseline["flag"][0, :, 0], [False, False])
    np.testing.assert_allclose(baseline["weight"][0, 0], 5., rtol=2e-7)


@pytest.mark.parametrize(("column", "input_format", "expected"), [
    ("data", "msv2", 4.),
    ("data", "msv4", 9.),
    ("model", "msv2", 1.),
    ("model", "msv4", 1.),
])
def test_regridding_obeys_visibility_column_noise_rules(tmp_path, column, input_format, expected):
    v2 = _planted_input(tmp_path / "noise_input")
    tasks.clearcal(vis=v2, addmodel=True)
    with closing(table()) as writer:
        assert writer.open(str(v2), nomodify=False)
        weight = writer.getcell("WEIGHT", 0)
        sigma = writer.getcell("SIGMA", 0)
        weight[0] = 9.
        sigma[0] = 0.5
        assert writer.putcell("WEIGHT", 0, weight)
        assert writer.putcell("SIGMA", 0, sigma)
    src = v2 if input_format == "msv2" else _to_msv4(v2)
    out = tmp_path / "noise_output.ps.zarr"
    tasks.mstransform(
        vis=src, outputvis=out, datacolumn=column, regridms=True, nchan=4, outformat="msv4",
    )
    baseline = _baseline(out)
    # MSv2 DATA uses 1 / SIGMA**2. MSv4 has no SIGMA column and uses
    # its stored WEIGHT. Regridding MODEL uses unit weights in either store.
    assert baseline["weight"][0, 0] == pytest.approx(expected)
    np.testing.assert_array_equal(baseline["flag"][0, :, 0], False)


@pytest.mark.parametrize("has_weight_spectrum", (True, False))
def test_regridding_preaverages_data_with_inverse_sigma_spectrum(tmp_path, has_weight_spectrum):
    v2 = _planted_input(tmp_path / "spectral_noise_input")
    with closing(table()) as writer:
        assert writer.open(str(v2), nomodify=False)
        columns = ["SIGMA_SPECTRUM"]
        if has_weight_spectrum:
            columns.append("WEIGHT_SPECTRUM")
        assert writer.addcols({
            name: {"valueType": "float", "ndim": 2, "shape": np.array([4, 8], dtype=np.int32)}
            for name in columns
        })
        sigmas = np.ones((4, 8, writer.nrows()), dtype=np.float32)
        sigmas[0, 1:3, 0] = 0.5
        sigmas[0, 4:6, 0] = 0.
        if has_weight_spectrum:
            weights = np.full_like(sigmas, 9.)
            assert writer.putcol("WEIGHT_SPECTRUM", weights)
        assert writer.putcol("SIGMA_SPECTRUM", sigmas)

    out = tmp_path / "spectral_noise.ps.zarr"
    tasks.mstransform(
        vis=v2, outputvis=out, datacolumn="data", regridms=True, chanaverage=True, chanbin=2,
        mode="frequency", start="44.064GHz", width="256MHz", nchan=3, outformat="msv4",
    )
    baseline = _baseline(out)
    # Pair weights are (1, 4) and (4, 1), independently of the stored 9s.
    np.testing.assert_allclose(
        baseline["data"][0, :, 0], [3.2 + 2.4j, 10.8 - 7.6j, 0j], rtol=2e-7,
    )
    np.testing.assert_array_equal(baseline["flag"][0, :, 0], [False, False, True])
    np.testing.assert_allclose(baseline["weight"][0, 0], 5., rtol=2e-7)


@pytest.mark.parametrize("operation", ("regrid", "hanning"))
def test_spectral_transform_preserves_selected_group_flags_and_refuses_distinct_groups(
    tmp_path, operation,
):
    v2 = _planted_input(tmp_path / "groups_input")
    tasks.clearcal(vis=v2)
    v4 = _to_msv4(v2)
    dataset = next(v4.glob("*/FLAG/zarr.json")).parents[1]
    flags = json.loads((dataset / "FLAG" / "zarr.json").read_text())
    flags["fill_value"] = True
    corrected = dataset / "FLAG_CORRECTED"
    corrected.mkdir()
    (corrected / "zarr.json").write_text(json.dumps(flags))
    group_meta = dataset / "zarr.json"
    metadata = json.loads(group_meta.read_text())
    metadata["attributes"]["data_groups"]["corrected"]["flag"] = "FLAG_CORRECTED"
    group_meta.write_text(json.dumps(metadata))

    if operation == "hanning":
        task, options = tasks.hanningsmooth, {}
    else:
        task, options = tasks.mstransform, {"regridms": True, "nchan": 4}
    selected = tmp_path / "corrected.ps.zarr"
    task(vis=v4, outputvis=selected, datacolumn="corrected", outformat="msv4", **options)
    np.testing.assert_array_equal(_baseline(selected)["flag"], True)
    refused = tmp_path / "all.ps.zarr"
    with pytest.raises(tasks.TaskParameterError) as error:
        task(vis=v4, outputvis=refused, datacolumn="all", outformat="msv4", **options)
    assert error.value.completion.parameter == "datacolumn"
    assert not refused.exists()


def test_regridding_checks_the_frames_of_selected_integrations(tmp_path):
    v4 = _to_msv4(_planted_input(tmp_path / "lsrk_input"))
    later = _to_msv4(_planted_input(tmp_path / "later_input", time_shift=3600.))
    extra = next(later.glob("*/frequency/zarr.json")).parents[1]
    other = v4 / "unselected_topocentric_window"
    copytree(extra, other)
    axis = other / "frequency" / "zarr.json"
    metadata = json.loads(axis.read_text())
    metadata["attributes"]["observer"] = "TOPO"
    metadata["attributes"]["spectral_window_name"] = "other_window"
    metadata["attributes"]["reference_frequency"]["attrs"]["observer"] = "TOPO"
    axis.write_text(json.dumps(metadata))

    cutoff = datetime(1858, 11, 17, tzinfo=timezone.utc) + timedelta(seconds=FIRST_TIME + 600)
    out = tmp_path / "early_only.ps.zarr"
    tasks.mstransform(
        vis=v4, outputvis=out, datacolumn="data", regridms=True, outframe="LSRK", nchan=4,
        timerange=cutoff.strftime("<%Y/%m/%d/%H:%M:%S"), outformat="msv4",
    )
    sig = _baseline(out)
    assert sig["time"].size == 12
    assert sig["time"][0] == pytest.approx(FIRST_TIME, abs=2e-6, rel=0)
    with closing(msmetadata()) as metadata:
        assert metadata.open(str(out))
        assert metadata.nspw() == 1
        assert metadata.reffreq(0)["refer"] == "LSRK"


def _check_concatenated_samples(path: Path, appended_weight: float):
    baseline = _baseline(path)
    # This baseline has 12 integrations per input; compare the first of each.
    rows = [0, 12]
    np.testing.assert_allclose(baseline["time"][rows], FIRST_TIME + np.array([0., 3600.]),
                               rtol=0, atol=2e-6)
    np.testing.assert_array_equal(baseline["data"][0, :2, rows], [[4j, 4 + 2j], [3 - 3j, 7 - 5j]])
    np.testing.assert_array_equal(baseline["flag"][1, 1:5, rows], [[True, False, True, True]] * 2)
    np.testing.assert_array_equal(baseline["weight"][0, rows], [2., appended_weight])


def test_concat_all_four_pairings_mixed_inputs_and_inplace(tmp_path):
    v2_a = _planted_input(tmp_path / "cat_a")
    v2_b_src = _planted_input(tmp_path / "cat_b", time_shift=3600., offset=3 - 7j)
    v4_a = _to_msv4(v2_a)
    v4_b = _to_msv4(v2_b_src)

    for label, inputs, outfmt, target_name in (
        ("v2_to_v2", [v2_a, v2_b_src], "msv2", "out_v2_v2.ms"),
        ("v2_to_v4", [v2_a, v2_b_src], "msv4", "out_v2_v4.ps.zarr"),
        ("v4_to_v2", [v4_a, v4_b], "msv2", "out_v4_v2.ms"),
        ("v4_to_v4", [v4_a, v4_b], "msv4", "out_v4_v4.ps.zarr"),
        ("mixed_to_v4", [v2_a, v4_b], "msv4", "out_mixed_v4.ps.zarr"),
    ):
        out = tmp_path / target_name
        tasks.concat(
            vis=[str(p) for p in inputs],
            concatvis=str(out),
            outformat=outfmt,
            visweightscale=[1.0, 2.0],
        )
        summary = tasks.flagdata(vis=str(out), mode="summary")
        assert summary["total"] == 2 * 3840, label
        _check_concatenated_samples(out, appended_weight=4.)

    # In-place append into an existing MSv4 store preserves format and checks conflicting outformat.
    inplace = tmp_path / "inplace_v4.ps.zarr"
    copytree(v4_a, inplace)
    with pytest.raises(tasks.TaskParameterError) as conflict:
        tasks.run("concat", vis=[str(v4_b)], concatvis=str(inplace), outformat="msv2")
    assert conflict.value.completion.parameter == "outformat"

    tasks.concat(vis=[str(v4_b)], concatvis=str(inplace), visweightscale=[1.5])
    assert tasks.flagdata(vis=str(inplace), mode="summary")["total"] == 2 * 3840
    _check_concatenated_samples(inplace, appended_weight=3.)


@pytest.mark.parametrize(("outformat", "suffix"), [("msv2", ".ms"), ("msv4", ".ps.zarr")])
def test_transform_accepts_xradio_input(tmp_path, outformat, suffix):
    xradio = trial_store(tmp_path, "ms_trial.ps.zarr")
    # The paired MSv2 archive is the input XRADIO 1.3.1 encoded. Read its
    # MAIN columns directly to get the expected W08–W16 baseline samples.
    reference = trial_store(tmp_path, "ms_trial.ms")
    baseline_rows = np.arange(0, 120, 10)
    raw = {
        name: values[..., baseline_rows]
        for name, values in read_columns(reference, ("DATA", "FLAG", "WEIGHT", "TIME")).items()
    }
    assert not raw["FLAG"][0, :, :2].any()

    split = tmp_path / f"split{suffix}"
    tasks.split(vis=xradio, outputvis=split, datacolumn="data", spw="0:1~4", width=2,
                keepflags=True, outformat=outformat)
    selected = _baseline(split)
    expected = raw["DATA"][0, 1:5, 0].reshape(2, 2).mean(axis=1)
    np.testing.assert_allclose(selected["data"][0, :, 0], expected, rtol=2e-7)
    np.testing.assert_array_equal(selected["flag"][0, :, 0], [False, False])
    np.testing.assert_allclose(selected["weight"][0, 0], 2. * raw["WEIGHT"][0, 0], rtol=2e-7)

    transform = tmp_path / f"transform{suffix}"
    tasks.mstransform(vis=xradio, outputvis=transform, datacolumn="data", chanaverage=True,
                      chanbin=2, timeaverage=True, timebin="20s", hanning=True, outformat=outformat)
    averaged = _baseline(transform)
    samples = raw["DATA"][0, :, :2].T.reshape(2, 4, 2).mean(axis=2)
    weights = raw["WEIGHT"][0, :2]
    kernel = np.array([0.25, 0.5, 0.25])
    expected = np.convolve(np.average(samples, axis=0, weights=weights), kernel, mode="valid")
    np.testing.assert_allclose(averaged["data"][0, 1:-1, 0], expected, rtol=2e-7)
    np.testing.assert_array_equal(averaged["flag"][0, :, 0], [True, False, False, True])
    edge = 2. * weights.sum()
    interior = edge / (kernel @ kernel)
    if outformat == "msv4":
        expected_weights = np.array([edge, interior, interior, edge])
        np.testing.assert_allclose(
            _msv4_channel_weights(transform, tmp_path / "xradio_chan_weights", 4),
            expected_weights,
            rtol=2e-7,
        )
        np.testing.assert_allclose(averaged["weight"][0, 0], expected_weights.mean(), rtol=2e-7)
    else:
        np.testing.assert_allclose(averaged["weight"][0, 0], interior, rtol=2e-7)

    concat = tmp_path / f"concat{suffix}"
    appended = _to_msv4(_planted_input(tmp_path / "appended", time_shift=3600., offset=3 - 7j))
    tasks.concat(vis=[xradio, appended], concatvis=concat, visweightscale=[1., 2.], outformat=outformat)
    products = [concat]
    if outformat == "msv4":
        tasks.concat(vis=[appended], concatvis=xradio, visweightscale=[2.])
        products.append(xradio)
    for product in products:
        combined = _baseline(product)
        assert combined["time"].size == 24
        for name, values in raw.items():
            np.testing.assert_array_equal(combined[name.lower()][..., :12], values, err_msg=name)
        np.testing.assert_array_equal(combined["data"][0, :2, 12], [3 - 3j, 7 - 5j])
        np.testing.assert_array_equal(combined["weight"][0, 12], 4.)


def test_transform_msv4_c6_refusals(tmp_path):
    v4 = trial_store(tmp_path, "ms_trial.ps.zarr")
    for name, extra in (
        ("docallib", dict(docallib=True, callib="missing.txt", outputvis=str(tmp_path / "no_cal.ps.zarr"))),
        ("createmms", dict(createmms=True, outputvis=str(tmp_path / "no_mms.ps.zarr"))),
        ("taql", dict(taql="ANTENNA1 == 0", outputvis=str(tmp_path / "no_taql.ps.zarr"))),
        ("usewtspectrum", dict(usewtspectrum=True, outformat="msv2", outputvis=str(tmp_path / "no_wtspec.ms"))),
        ("outframe", dict(regridms=True, outframe="SOURCE", outputvis=str(tmp_path / "no_frame.ms"))),
        ("nspw", dict(regridms=True, nspw=2, outputvis=str(tmp_path / "no_nspw.ms"))),
        ("spw", dict(regridms=True, spw="0:0~7^2", outputvis=str(tmp_path / "no_stride.ms"))),
        ("width", dict(
            regridms=True, mode="velocity", veltype="optical", restfreq="44GHz",
            start="-430000m/s", width="-1000000m/s", nchan=3, outputvis=str(tmp_path / "no_width.ms"),
        )),
    ):
        with pytest.raises(tasks.TaskParameterError) as refusal:
            tasks.run("mstransform", vis=str(v4), datacolumn="data", **extra)
        assert refusal.value.completion.parameter == name
        assert not Path(extra["outputvis"]).exists()
