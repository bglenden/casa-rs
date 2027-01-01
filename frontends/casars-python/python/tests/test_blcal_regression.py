# SPDX-License-Identifier: LGPL-3.0-or-later
"""Compare non-closing baseline calibration and its application with CASA."""

import json
from shutil import copytree

import numpy as np
import pytest

from casars import tasks
from _ms_fixtures import opened, unpack_reference


ROW_KEYS = ("ANTENNA2", "ANTENNA1", "TIME", "SPECTRAL_WINDOW_ID", "FIELD_ID", "OBSERVATION_ID")


@pytest.fixture(scope="module")
def reference_root(tmp_path_factory):
    return unpack_reference(tmp_path_factory.mktemp("casa-blcal"), "casa_blcal.tar.xz")


def assert_solution(caltable, reference):
    with opened(caltable) as actual:
        assert actual.getkeyword("VisCal") == str(reference["VisCal"])
        order = np.lexsort([actual.getcol(key) for key in ROW_KEYS])
        for key in (*ROW_KEYS, "FLAG", "SNR", "PARAMERR", "SCAN_NUMBER", "INTERVAL"):
            if key != "TIME":
                np.testing.assert_array_equal(actual.getcol(key)[..., order], reference[key], err_msg=key)
        np.testing.assert_allclose(actual.getcol("TIME")[order], reference["TIME"], rtol=0, atol=1e-5)
        parameters = actual.getcol("CPARAM")[..., order]
        valid = ~reference["FLAG"]
        target = reference["CPARAM"][valid]
        assert np.linalg.norm(parameters[valid] - target) < 2e-6 * np.linalg.norm(target)
        np.testing.assert_array_equal(parameters[~valid], reference["CPARAM"][~valid])


@pytest.mark.parametrize("case", [
    "scalar", "frequency", "phase-only", "amplitude-only", "time-bin", "channel-bin",
    "normalized", "four-correlations", "intent", "combine-windows",
])
def test_blcal_recovers_nonclosing_response(tmp_path, reference_root, case):
    with np.load(reference_root / f"{case}.npz") as reference:
        metadata = json.loads(str(reference["metadata"]))
        vis = tmp_path / "input.ms"
        copytree(reference_root / metadata["source"], vis)
        caltable = tmp_path / "baseline.cal"
        tasks.blcal(str(vis), str(caltable), field="FLUX", **metadata["options"])
        assert_solution(caltable, reference)
        if "applied_CORRECTED_DATA" not in reference:
            return

        tasks.applycal(str(vis), field="FLUX", gaintable=[str(caltable)], calwt=True, flagbackup=False)
        with opened(vis) as actual:
            flags = actual.getcol("FLAG")
            corrected = actual.getcol("CORRECTED_DATA")
            np.testing.assert_array_equal(flags, reference["applied_FLAG"])
            np.testing.assert_array_equal(actual.getcol("WEIGHT"), reference["applied_WEIGHT"])
            expected = reference["applied_CORRECTED_DATA"][~flags]
            assert np.linalg.norm(corrected[~flags] - expected) < 2e-6 * np.linalg.norm(expected)
            if case == "frequency":
                selected = (actual.getcol("FIELD_ID") == 0)[None, None, :] & ~flags
                model = actual.getcol("MODEL_DATA")[selected]
                raw = actual.getcol("DATA")[selected]
                assert np.linalg.norm(raw - model) > .1 * np.linalg.norm(model)
                np.testing.assert_allclose(corrected[selected], model, atol=2e-6, rtol=2e-6)


def test_blcal_selected_window_metadata(tmp_path, reference_root):
    with np.load(reference_root / "combine-windows.npz") as reference:
        source = json.loads(str(reference["metadata"]))["source"]
    vis = tmp_path / "input.ms"
    copytree(reference_root / source, vis)
    caltable = tmp_path / "baseline.cal"
    tasks.blcal(str(vis), str(caltable), field="FLUX", spw="0:1~3;8~10,1:4~7")

    with opened(vis / "SPECTRAL_WINDOW") as data, opened(caltable / "SPECTRAL_WINDOW") as solved:
        for window, channels in enumerate(([1, 2, 3, 8, 9, 10], [4, 5, 6, 7])):
            frequencies = data.getcell("CHAN_FREQ", window)[channels]
            widths = data.getcell("CHAN_WIDTH", window)[channels]
            assert solved.getcell("NUM_CHAN", window) == 1
            np.testing.assert_allclose(solved.getcell("CHAN_FREQ", window), [frequencies.mean()], rtol=1e-12)
            np.testing.assert_allclose(solved.getcell("CHAN_WIDTH", window), [widths.sum()], rtol=1e-12)
