# SPDX-License-Identifier: LGPL-3.0-or-later
"""Check independent CASA fits and spectra for single-dish observations."""

import json
from shutil import copytree

import numpy as np
import pytest

from casars import tasks, tools
from _ms_fixtures import opened, unpack_reference


@pytest.fixture(scope="module")
def reference_root(tmp_path_factory):
    return unpack_reference(tmp_path_factory.mktemp("casa-sdspectra"), "casa_sdspectra.tar.xz")


def assert_fit_report(actual, reference, *, ordered=True):
    left = reference.read_text().splitlines()
    right = actual.read_text().splitlines()
    assert right[0] == left[0]
    if not ordered:
        left[1:] = sorted(left[1:])
        right[1:] = sorted(right[1:])
    for want, got in zip(left[1:], right[1:], strict=True):
        a, b = want.split("\t"), got.split("\t")
        assert a[:8] == b[:8]
        np.testing.assert_allclose(np.asarray(b[8:11], float), np.asarray(a[8:11], float),
                                   rtol=2e-4, atol=4e-5)


@pytest.mark.parametrize("case", ["separate", "joint", "lorentzian", "polarization",
                                  "time-polarization"])
def test_sdfit_line_parameters_match_casa(tmp_path, reference_root, case):
    reference = json.loads((reference_root / f"{case}.json").read_text())
    vis = tmp_path / "input.ms"
    copytree(reference_root / reference["source"], vis)
    report = tmp_path / "fits.txt"
    actual = tasks.sdfit(str(vis), outfile=str(report), **reference["options"])
    assert actual["nfit"] == reference["result"]["nfit"]
    for key in ("cent", "peak", "fwhm"):
        for got, expected in zip(actual[key], reference["result"][key], strict=True):
            np.testing.assert_allclose(got, expected, rtol=2e-4, atol=4e-5, err_msg=key)
    assert_fit_report(report, reference_root / f"{case}.txt")
    if case == "lorentzian":
        fitted = [actual[key][0][0][0] for key in ("peak", "cent", "fwhm")]
        np.testing.assert_allclose(fitted, [4.5, 52.2, 10.1], rtol=0, atol=.08)
    if case == "polarization":
        assert actual["nfit"][0] == 1
        assert actual["peak"][0][0][0] == pytest.approx(6.8, abs=.02)


def test_sdfit_excludes_flagged_and_skipped_spikes_from_line_estimates(tmp_path, reference_root):
    vis = tmp_path / "lines.ms"
    copytree(reference_root / "time-polarization.ms", vis)
    with opened(vis, writable=True) as table:
        data, flags = table.getcol("DATA"), table.getcol("FLAG")
        # The fixture has Gaussians centered at channel 43 with FWHM 8.
        data[1] *= -1
        flags[0, 45] = True
        data[0, 45] = 50
        data[1, 70] = 50  # Unflagged, skipped by the stride.
        assert table.putcol("DATA", data)
        assert table.putcol("FLAG", flags)

    result = tasks.sdfit(str(vis), spw="1:9~85^4", nfit=[1])
    assert result["nfit"] == [1] * 8
    for key, expected in (("peak", [2, -8, 3, -10, 4, -12, 5, -14]), ("cent", 43), ("fwhm", 8)):
        values, errors = np.asarray(result[key])[:, 0].T
        np.testing.assert_allclose(values, expected, rtol=0, atol=1e-5, err_msg=key)
        np.testing.assert_allclose(errors, 0, rtol=0, atol=1e-5, err_msg=key)


@pytest.mark.parametrize("kernel", ["gaussian", "boxcar"])
def test_sdsmooth_spectra_and_flags_match_casa(tmp_path, reference_root, kernel):
    with np.load(reference_root / f"{kernel}.npz") as expected:
        options = json.loads(str(expected["options"]))
        vis = tmp_path / "input.ms"
        copytree(reference_root / "smooth-input.ms", vis)
        output = tmp_path / "convolved.ms"
        tasks.sdsmooth(str(vis), outfile=str(output), **options)
        with opened(output) as actual:
            for key in ("TIME", "DATA_DESC_ID", "FIELD_ID", "ANTENNA1", "ANTENNA2", "FLAG", "FLAG_ROW"):
                np.testing.assert_array_equal(actual.getcol(key), expected[key], err_msg=key)
            for key in ("DATA", "WEIGHT", "SIGMA", "WEIGHT_SPECTRUM", "SIGMA_SPECTRUM"):
                np.testing.assert_allclose(actual.getcol(key), expected[key], rtol=2e-6, atol=1e-5,
                                           err_msg=key)
            smoothed = actual.getcell("DATA", 0)
            timestamp = actual.getcell("TIME", 0)
        with opened(vis) as original:
            index = int(np.flatnonzero(original.getcol("TIME") == timestamp)[0])
            name = "CORRECTED_DATA" if options.get("datacolumn") else "DATA"
            raw = original.getcell(name, index).real
            flags = original.getcell("FLAG", index)
        assert np.linalg.norm(smoothed - raw) > 0.05 * np.linalg.norm(raw)
        if kernel == "boxcar":
            # An interior sample is the four-point mean, with flagged channels contributing zero.
            np.testing.assert_allclose(smoothed[:, 50], np.where(flags, 0., raw)[:, 48:52].mean(1),
                                       rtol=0, atol=1e-5)


def test_sdsmooth_corrected_noise_distinguishes_nan_and_zero(tmp_path, reference_root):
    vis = tmp_path / "input.ms"
    copytree(reference_root / "smooth-input.ms", vis)
    with opened(vis, writable=True) as table:
        weights = np.full_like(table.getcol("WEIGHT_SPECTRUM"), 4.)
        weights[:, 8] = np.nan
        weights[1, 20] = 0.
        flags = np.zeros_like(weights, dtype=bool)
        flags[1, 8] = True
        assert table.putcol("WEIGHT_SPECTRUM", weights)
        assert table.putcol("FLAG", flags)

    output = tmp_path / "smooth.ms"
    tasks.sdsmooth(str(vis), outfile=str(output), kernel="boxcar", kwidth=2, datacolumn="corrected")
    # CASA 6.7.6.14 propagates noise with [1/2, 1/2, 0]. Zero weight
    # omits a variance term, but even 0 / NaN contaminates the sum.
    expected = np.full(weights.shape[:2], 8.)
    expected[:, [0, -1]] = 4.
    expected[:, 7:10] = np.nan
    expected[1, 20:22] = 16.
    with opened(output) as table:
        np.testing.assert_array_equal(table.getcell("WEIGHT_SPECTRUM", 0), expected)
        np.testing.assert_array_equal(table.getcell("SIGMA_SPECTRUM", 0)[:, 7:10], -1.)
        # Only the second hand excludes the NaN windows from its scalar mean.
        np.testing.assert_array_equal(table.getcell("WEIGHT", 0), [np.nan, 8.])
        np.testing.assert_array_equal(table.getcell("FLAG", 0), flags[:, :, 0])


@pytest.mark.parametrize("kernel", ["boxcar", "gaussian"])
def test_msv4_smoothing_matches_casa(tmp_path, reference_root, kernel):
    # The independent CASA fixture contains two cross-correlations. Only
    # the 240 autocorrelations are part of the single-dish product.
    source = tmp_path / "autos.ms"
    tasks.split(vis=str(reference_root / "smooth-input.ms"), outputvis=str(source),
                antenna="0&&&", datacolumn="all")
    if kernel == "gaussian":
        # MSv4 stores a single channel weight. For observed DATA supply
        # CASA's inverse sigma squared instead of the corrected weight.
        table = tools.table()
        assert table.open(str(source), nomodify=False)
        try:
            sigma = table.getcol("SIGMA_SPECTRUM")
            assert table.putcol("WEIGHT_SPECTRUM", 1. / np.square(sigma))
        finally:
            table.close()
    store = tmp_path / "autos.ps.zarr"
    tasks.msconvert(vis=str(source), outputvis=str(store), outformat="msv4", withpointing=False)
    product = tmp_path / "smooth.ps.zarr"
    with np.load(reference_root / f"{kernel}.npz") as expected:
        options = json.loads(str(expected["options"]))
        if kernel == "boxcar":
            tasks.sdsmooth(str(store), outfile=str(product), **options)
        else:
            sd = tools.singledishms()
            assert sd.open(str(store))
            try:
                assert sd.smooth(type=kernel, width=options["kwidth"], outfile=str(product))
            finally:
                sd.close()
        ms = tools.ms()
        assert ms.open(str(product))
        try:
            actual = ms.getdata(["data", "flag", "time"])
            order = np.argsort(actual["time"])
            ref = np.argsort(expected["TIME"])
            np.testing.assert_allclose(actual["time"][order], expected["TIME"][ref], rtol=0, atol=1e-6)
            np.testing.assert_array_equal(actual["flag"][..., order], expected["FLAG"][..., ref])
            np.testing.assert_allclose(actual["data"][..., order], expected["DATA"][..., ref],
                                       rtol=2e-6, atol=1e-5)
            # Under #3358, width=1 ms.getdata returns the full-window mean of finite
            # positive channel weights. Check both that summary and the stored spectra.
            raw_weights = ms.getdata(["weight", "time"])
            raw_order = np.argsort(raw_weights["time"])
            ref_weights = expected["WEIGHT_SPECTRUM"][..., ref]
            valid = np.isfinite(ref_weights) & (ref_weights > 0)
            expected_mean = np.where(valid, ref_weights, 0.0).sum(axis=1) / np.maximum(
                valid.sum(axis=1), 1
            )
            np.testing.assert_allclose(
                raw_weights["weight"][:, raw_order], expected_mean, rtol=2e-6, atol=1e-5
            )
            for channel in (0, 2, 50, 95):
                chan_ms = tmp_path / f"chan_{channel}.ms"
                tasks.split(
                    vis=str(product),
                    outputvis=str(chan_ms),
                    spw=f"0:{channel},1:{channel}",
                    datacolumn="data",
                    outformat="msv2",
                )
                with opened(chan_ms) as chan_table:
                    weight = chan_table.getcol("WEIGHT")
                    chan_order = np.argsort(chan_table.getcol("TIME"))
                np.testing.assert_allclose(
                    weight[:, chan_order],
                    expected["WEIGHT_SPECTRUM"][:, channel, :][:, ref],
                    rtol=2e-6,
                    atol=1e-5,
                )
        finally:
            ms.close()


@pytest.fixture(scope="module")
def total_power_stores(reference_root, tmp_path_factory):
    root = tmp_path_factory.mktemp("total-power")
    source = root / "autos.ms"
    store = root / "autos.ps.zarr"
    tasks.split(vis=str(reference_root / "smooth-input.ms"), outputvis=str(source),
                antenna="0&&&", datacolumn="all")
    tasks.msconvert(vis=str(source), outputvis=str(store), outformat="msv4", withpointing=False)
    return source, store


def test_total_power_row_counts(total_power_stores):
    # CASA 6.7.6.14 on the two-window autocorrelation split.
    for source in total_power_stores:
        metadata = tools.msmetadata()
        assert metadata.open(str(source))
        assert metadata.nrows(autoc=False) == 0
        assert metadata.nrows(autoc=False, flagged=False) == 0
        assert metadata.nrows() == 240
        assert metadata.nrows(flagged=False) == pytest.approx(229 + 1 / 24, abs=1e-10)
        assert metadata.done()


@pytest.mark.parametrize("case", ["separate", "joint", "lorentzian"])
def test_msv4_sdfit_matches_casa(tmp_path, reference_root, total_power_stores, case):
    _, store = total_power_stores
    reference = json.loads((reference_root / f"{case}.json").read_text())
    report = tmp_path / "fits.txt"
    actual = tasks.sdfit(str(store), outfile=str(report), **reference["options"])
    assert actual["nfit"] == reference["result"]["nfit"]
    # The processing set visits integrations in time order.
    assert_fit_report(report, reference_root / f"{case}.txt", ordered=False)


def test_msv4_baseline_subtracts_masked_polynomial(tmp_path, total_power_stores):
    products = []
    for source, filename in zip(total_power_stores, ("out.ms", "out.ps.zarr"), strict=True):
        output = tmp_path / filename
        tasks.sdbaseline(str(source), outfile=str(output), datacolumn="data", blformat=[""],
                         blfunc="poly", order=2, spw="0:0~10;84~95")
        ms = tools.ms()
        assert ms.open(str(output))
        try:
            values = ms.getdata(["time", "flag", "data"])
            order = np.argsort(values["time"])
            products.append({k: v[..., order] for k, v in values.items()})
        finally:
            ms.close()
    expected, actual = products
    np.testing.assert_allclose(actual["time"], expected["time"], rtol=0, atol=1e-6)
    np.testing.assert_array_equal(actual["flag"], expected["flag"])
    np.testing.assert_allclose(actual["data"], expected["data"], rtol=2e-6, atol=1e-5)


def test_msv4_fits_refuse_unsupported_weights_and_averaging(tmp_path, total_power_stores):
    _, store = total_power_stores
    output = tmp_path / "out.ps.zarr"
    with pytest.raises(RuntimeError, match="updateweight"):
        tasks.sdbaseline(str(store), outfile=str(output), datacolumn="data", blformat=[""],
                         updateweight=True)
    assert not output.exists()
    report = tmp_path / "fit.txt"
    with pytest.raises(RuntimeError, match="unaveraged"):
        tasks.sdfit(str(store), outfile=str(report), timebin="8s")
    assert not report.exists()


def double_circle_scan(source, vis, spw):
    tasks.split(vis=str(source), outputvis=str(vis), spw=spw, datacolumn="data")
    with opened(vis, writable=True) as table:
        n = table.nrows()
        for name, value in (("FIELD_ID", 0), ("SCAN_NUMBER", 1), ("STATE_ID", 0)):
            assert table.putcol(name, np.full(n, value, dtype=np.int32))
        # MSv2 associates sorted pointing queries with scan row order.
        times = np.sort(table.getcol("TIME"))
        for key in ("TIME", "TIME_CENTROID"):
            assert table.putcol(key, times)
    with opened(vis / "FIELD") as field:
        center = field.getcell("REFERENCE_DIR", 0)
    with opened(vis / "POINTING", writable=True) as table:
        beam = table.getcol("DIRECTION")
        beam[:] = center[..., None]
        beam[0, 0, np.isin(table.getcol("TIME"), times[:5])] += .002
        assert table.putcol("DIRECTION", beam)
    return times


def test_double_circle_selected_float_channel(tmp_path, total_power_stores):
    vis = tmp_path / "circle.ms"
    times = double_circle_scan(total_power_stores[0], vis, "0")
    # Distinct receptor ramps at channel 48. Other channels are flagged,
    # and neither the complex DATA nor an adjacent channel gives this gain.
    with opened(vis, writable=True) as table:
        flags = np.ones_like(table.getcol("FLAG"))
        flags[:, 48] = False
        flags[1, 48, 10] = True
        assert table.putcol("FLAG", flags)
        assert table.putcol("FLAG_ROW", np.arange(len(times)) == 21)
        power = np.full(flags.shape, 9., dtype=np.float32)
        power[:, 48] = np.linspace([1., 3.], [2., 1.], len(times)).T
        assert table.addcols({"FLOAT_DATA": {"valueType": "float", "ndim": 2}})
        assert table.putcol("FLOAT_DATA", power)
    with opened(vis / "SPECTRAL_WINDOW", writable=True) as axis:
        frequencies = axis.getcell("CHAN_FREQ", 0)
        frequencies = frequencies[0] - np.arange(len(frequencies)) * 2.1e6
        assert axis.putcell("CHAN_FREQ", 0, frequencies)
        assert axis.putcell("CHAN_WIDTH", 0, np.full_like(frequencies, -2.1e6))
        assert axis.putcell("EFFECTIVE_BW", 0, np.full_like(frequencies, 1.8e6))
    cal = tmp_path / "gain.cal"
    tasks.sdgaincal(str(vis), outfile=str(cal), spw="0:48", radius="15arcsec", smooth=False)
    # CASA 6.7.6.14 writes the selected channel's absolute width to both columns.
    with opened(cal / "SPECTRAL_WINDOW") as axis:
        np.testing.assert_array_equal(axis.getcell("CHAN_FREQ", 0), frequencies[48:49])
        for name in ("CHAN_WIDTH", "EFFECTIVE_BW"):
            np.testing.assert_array_equal(axis.getcell(name, 0), [2.1e6])
    keep = np.delete(np.arange(len(times)), [0, 1, 2, 3, 4, 10, 21])
    selected = power[:, 48:49, keep].astype(float)
    with opened(cal) as solution:
        np.testing.assert_array_equal(solution.getcol("TIME"), times[keep])
        np.testing.assert_array_equal(solution.getcol("FLAG"), False)
        expected = np.sqrt(selected / selected.mean(axis=2, keepdims=True))
        np.testing.assert_allclose(solution.getcol("CPARAM"), expected, rtol=2e-6)


@pytest.mark.parametrize("smooth", [False, True])
def test_msv4_doublecircle_gain(tmp_path, total_power_stores, smooth):
    vis = tmp_path / "circle.ms"
    n = len(double_circle_scan(total_power_stores[0], vis, "0:48"))
    with opened(vis, writable=True) as table:
        power = np.broadcast_to(np.linspace(1, 2, n), (2, 1, n)).astype(np.complex64)
        assert table.putcol("DATA", power)
        flags = table.getcol("FLAG")
        flags[0, 0, 10] = True
        assert table.putcol("FLAG", flags)
    store = tmp_path / "circle.ps.zarr"
    tasks.msconvert(vis=str(vis), outputvis=str(store), outformat="msv4", withpointing=True)
    results = []
    for path in (vis, store):
        cal = tmp_path / (path.name + ".cal")
        tasks.sdgaincal(infile=str(path), outfile=str(cal), radius="15arcsec", smooth=smooth)
        with opened(cal) as solution:
            assert solution.nrows() == n - 6
            results.append({key: solution.getcol(key) for key in (
                "TIME", "CPARAM", "FLAG", "SNR", "PARAMERR", "SCAN_NUMBER",
                "ANTENNA1", "FIELD_ID", "SPECTRAL_WINDOW_ID")})
    for key, expected in results[0].items():
        np.testing.assert_array_equal(results[1][key], expected, err_msg=key)
