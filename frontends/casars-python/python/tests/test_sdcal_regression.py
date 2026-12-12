# SPDX-License-Identifier: LGPL-3.0-or-later
"""Check total-power sky subtraction and exposure weights against CASA."""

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
def calibration_reference(tmp_path_factory):
    root = tmp_path_factory.mktemp("casa-sdcal")
    fixture = Path(__file__).parent / "data/casa_sdcal.tar.xz"
    with tarfile.open(fixture) as archive:
        options = {"filter": "data"} if sys.version_info >= (3, 12) else {}
        archive.extractall(root, **options)
    return root


@contextmanager
def opened(path, *, writable=False):
    table = tools.table()
    assert table.open(str(path), nomodify=not writable)
    try:
        yield table
    finally:
        assert table.close()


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
