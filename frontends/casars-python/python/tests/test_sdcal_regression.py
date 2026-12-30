# SPDX-License-Identifier: LGPL-3.0-or-later
"""Check total-power sky subtraction and exposure weights against CASA."""

import json
from shutil import copytree

import numpy as np
import pytest

from casars import tasks
from _ms_fixtures import opened, unpack_reference


@pytest.fixture(scope="module")
def calibration_reference(tmp_path_factory):
    return unpack_reference(tmp_path_factory.mktemp("casa-sdcal"), "casa_sdcal.tar.xz")


def assert_solution(path, kind, reference):
    with opened(path) as table:
        for name in ("INTERVAL", "ANTENNA1", "ANTENNA2", "FIELD_ID", "SPECTRAL_WINDOW_ID",
                     "SCAN_NUMBER", "FLAG", "SNR", "PARAMERR"):
            np.testing.assert_array_equal(table.getcol(name), reference[f"{kind}_{name}"],
                                          err_msg=name)
        np.testing.assert_allclose(table.getcol("TIME"), reference[f"{kind}_TIME"],
                                   rtol=0, atol=1e-6)
        np.testing.assert_allclose(table.getcol("FPARAM"), reference[f"{kind}_FPARAM"],
                                   rtol=2e-7, atol=3e-7)


def assert_sample(table, reference, kind, interpolation):
    row = 73
    times = reference["sky_TIME"]
    sky = reference["sky_FPARAM"]
    exposure = table.getcell("EXPOSURE", row)
    fraction = (table.getcell("TIME", row) - times[0]) / (times[1] - times[0])
    assert .1 < fraction < .4
    raw = table.getcell("FLOAT_DATA" if kind == "float" else "DATA", row)
    if interpolation == "nearest":
        sky_reference = sky[..., 0]
        reference_variance = 1. / 5.
    else:
        sky_reference = (1. - fraction) * sky[..., 0] + fraction * sky[..., 1]
        reference_variance = (1. - fraction)**2 / 5. + fraction**2 / 11.
    corrected = (raw - sky_reference) / sky_reference
    assert np.max(np.abs(corrected)) > .05
    if kind == "mapped":
        temperature = reference["tsys_FPARAM"][..., 1]
        corrected *= 4. * temperature
    else:
        np.testing.assert_allclose(table.getcell("WEIGHT", row),
                                   .25 / (1. + exposure * reference_variance), rtol=5e-6)
    np.testing.assert_allclose(table.getcell("CORRECTED_DATA", row), corrected,
                               rtol=4e-6, atol=1e-4 if kind == "mapped" else 3e-7)


@pytest.mark.parametrize("case", ["data-nearest", "data-linear", "float-nearest", "float-linear",
                                  "mapped-linear"])
def test_sdcal_sky_and_temperature_application_match_casa(tmp_path, calibration_reference, case):
    with np.load(calibration_reference / f"{case}.npz") as reference:
        metadata = json.loads(str(reference["metadata"]))
        vis = tmp_path / metadata["vis"]
        copytree(calibration_reference / metadata["vis"], vis)
        sky = tmp_path / "sky.cal"
        tasks.sdcal(str(vis), "ps", outfile=str(sky))
        assert_solution(sky, "sky", reference)

        terms = [str(sky)]
        mapping = {}
        if metadata["kind"] == "mapped":
            tsys = tmp_path / "tsys.cal"
            gain = tmp_path / "jyperk.cal"
            tasks.sdcal(str(vis), "tsys", outfile=str(tsys))
            assert_solution(tsys, "tsys", reference)
            tasks.gencal(str(vis), str(gain), "jyperk",
                         str(calibration_reference / "jyk-factors.csv"))
            terms = [str(tsys), str(gain), *terms]
            mapping = {1: [0]}
        tasks.sdcal(str(vis), "apply", applytable=terms, spwmap=mapping, interp=metadata["interp"])
        with opened(vis) as actual:
            mapped = metadata["kind"] == "mapped"
            for name in ("FLAG", "FLAG_ROW", "SIGMA"):
                np.testing.assert_array_equal(actual.getcol(name), reference[name], err_msg=name)
            np.testing.assert_allclose(actual.getcol("WEIGHT"), reference["WEIGHT"], rtol=5e-6)
            np.testing.assert_allclose(actual.getcol("CORRECTED_DATA"), reference["CORRECTED_DATA"],
                                       rtol=4e-6, atol=2e-4 if mapped else 8e-7)
            assert_sample(actual, reference, metadata["kind"], metadata["interp"])


def test_sdcal_propagates_flags_from_finite_sky_reference(tmp_path, calibration_reference):
    with np.load(calibration_reference / "data-linear.npz") as reference:
        metadata = json.loads(str(reference["metadata"]))
    vis = tmp_path / "input.ms"
    copytree(calibration_reference / metadata["vis"], vis)
    sky = tmp_path / "sky.cal"
    tasks.sdcal(str(vis), "ps", outfile=str(sky))
    with opened(sky, writable=True) as calibration:
        flags = np.zeros_like(calibration.getcol("FLAG"))
        flags[0, 1, :] = True
        assert calibration.putcol("FLAG", flags)
        assert calibration.putcol("FPARAM", np.full(flags.shape, 2., dtype=np.float32))
    tasks.sdcal(str(vis), "apply", applytable=str(sky), interp="linear,linearflag")
    with opened(vis) as actual:
        raw = actual.getcol("DATA")
        np.testing.assert_allclose(actual.getcol("CORRECTED_DATA"), (raw - 2.) / 2.,
                                   rtol=0, atol=8e-7)
        expected_flags = np.zeros(raw.shape, dtype=bool)
        expected_flags[0, 1, :] = True
        np.testing.assert_array_equal(actual.getcol("FLAG"), expected_flags)


@pytest.mark.parametrize("case", ["map-edges", "raster-count", "raster-fraction"])
def test_sdcal_map_sky_references_match_casa(tmp_path, calibration_reference, case):
    with np.load(calibration_reference / f"{case}.npz") as reference:
        metadata = json.loads(str(reference["metadata"]))
        vis = tmp_path / "map.ms"
        copytree(calibration_reference / metadata["vis"], vis)
        sky = tmp_path / "sky.cal"
        tasks.sdcal(str(vis), metadata["mode"], outfile=str(sky), **metadata["options"])
        assert_solution(sky, "sky", reference)
        with opened(sky) as table:
            assert table.getkeyword("VisCal") == str(reference["type"])
            np.testing.assert_allclose(table.getcol("WEIGHT"), reference["weights"],
                                       rtol=2e-6, atol=8e-7)


def test_sdcal_raster_flagged_last_reference(tmp_path, calibration_reference):
    vis = tmp_path / "raster.ms"
    copytree(calibration_reference / "maps/raster.ms", vis)
    with opened(vis, writable=True) as table:
        row_flags = table.getcol("FLAG_ROW")
        row_flags[2] = True
        assert table.putcol("FLAG_ROW", row_flags)
        # CASA 6.7.6.14 skips the gap test on a flagged row. The first two
        # samples therefore contribute to the far end of this 11-point strip.
        rows = [0, 1, 8, 9, 10]
        flags = table.getcol("FLAG")
        flags[1, 0, rows] = True
        assert table.putcol("FLAG", flags)
        times = table.getcol("TIME")[rows]
        exposure = table.getcol("EXPOSURE")[rows]
        weights = np.where(flags[..., rows], 0., exposure)
        signal = table.getcol("DATA").real[..., rows]
    sky = tmp_path / "sky.cal"
    tasks.sdcal(str(vis), "otfraster", noff=3, outfile=str(sky))
    with opened(sky) as table:
        assert table.nrows() == 43
        assert table.getcell("TIME", 0) == pytest.approx(times.mean(), rel=0, abs=1e-6)
        assert table.getcell("INTERVAL", 0) == exposure.sum()
        total = weights.sum(axis=-1)
        expected = np.divide((signal * weights).sum(axis=-1), total,
                             out=np.zeros_like(total), where=total > 0)
        np.testing.assert_array_equal(table.getcell("FLAG", 0), total == 0)
        np.testing.assert_allclose(table.getcell("FPARAM", 0), expected, rtol=2e-6)


def test_msv4_position_switch_sky_matches_casa(tmp_path, calibration_reference):
    source = calibration_reference / "tp.aca.tp.sd.ms"
    store = tmp_path / "tp.ps.zarr"
    tasks.msconvert(vis=str(source), outputvis=str(store), outformat="msv4", withpointing=False)
    output = tmp_path / "sky.cal"
    tasks.sdcal(str(store), "ps", outfile=str(output))
    with np.load(calibration_reference / "data-linear.npz") as reference:
        assert_solution(output, "sky", reference)

    native = tmp_path / "native.cal"
    tasks.sdcal(str(source), "ps", outfile=str(native))
    with opened(native) as expected, opened(output) as actual:
        assert actual.getkeyword("MSName") == store.name
        for column in ("WEIGHT", "OBSERVATION_ID"):
            np.testing.assert_array_equal(actual.getcol(column), expected.getcol(column))

    refused = tmp_path / "selected.cal"
    with pytest.raises(tasks.TaskParameterError, match="full dataset"):
        tasks.sdcal(str(store), "ps", scan="1", outfile=str(refused))
    assert not refused.exists()


@pytest.mark.parametrize("msv4", [False, True])
def test_sdcal_position_switch_off_row_flags(tmp_path, calibration_reference, msv4):
    vis = tmp_path / "rowflags.ms"
    copytree(calibration_reference / "tp.aca.tp.sd.ms", vis)
    with opened(vis, writable=True) as table:
        # OFF pairs bookend 238 ON integrations. Only the second OFF row is usable.
        data = table.getcol("DATA")
        data[:] = 6
        data[..., 0] = 32
        data[..., 1] = 2
        assert table.putcol("DATA", data)
        assert table.putcol("FLAG", np.zeros(data.shape, dtype=bool))
        flags = np.zeros(table.nrows(), dtype=bool)
        flags[[0, -2, -1]] = True
        assert table.putcol("FLAG_ROW", flags)
        times = table.getcol("TIME")
        exposures = table.getcol("EXPOSURE")

    source = vis
    if msv4:
        source = tmp_path / "tp.ps.zarr"
        tasks.msconvert(vis=str(vis), outputvis=str(source), outformat="msv4", withpointing=False)
    sky = tmp_path / "rowflags.cal"
    tasks.sdcal(str(source), "ps", outfile=str(sky))
    with opened(sky) as table:
        np.testing.assert_allclose(table.getcol("TIME"), [times[1], times[-2:].mean()],
                                   rtol=0, atol=1e-6)
        np.testing.assert_array_equal(table.getcol("INTERVAL"), [exposures[1], exposures[-2:].sum()])
        np.testing.assert_array_equal(table.getcell("FPARAM", 0), np.full((2, 3), 2.))
        assert not table.getcell("FLAG", 0).any()
        np.testing.assert_array_equal(table.getcell("FPARAM", 1), np.zeros((2, 3)))
        assert table.getcell("FLAG", 1).all()

    # CASA 6.7.6.14 includes the row with power 32, reversing the ON signal's sign.
    tasks.sdcal(str(vis), "apply", applytable=str(sky), interp="nearest")
    with opened(vis) as table:
        np.testing.assert_array_equal(table.getcell("CORRECTED_DATA", 2), np.full((2, 3), 2.))
        assert not table.getcell("FLAG", 2).any()
        assert not table.getcell("FLAG_ROW", 2)
