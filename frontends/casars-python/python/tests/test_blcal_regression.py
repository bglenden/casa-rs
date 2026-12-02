# SPDX-License-Identifier: LGPL-3.0-or-later
"""Compare non-closing baseline calibration and its application with CASA."""

from contextlib import contextmanager
import json
from pathlib import Path
from shutil import copytree
import sys
import tarfile

import numpy as np
import pytest

from casars import tasks, tools


ROW_KEYS = ("ANTENNA2", "ANTENNA1", "TIME", "SPECTRAL_WINDOW_ID", "FIELD_ID", "OBSERVATION_ID")


@pytest.fixture(scope="module")
def reference_root(tmp_path_factory):
    root = tmp_path_factory.mktemp("casa-blcal")
    path = Path(__file__).parent / "data/casa_blcal.tar.xz"
    with tarfile.open(path) as archive:
        options = {"filter": "data"} if sys.version_info >= (3, 12) else {}
        archive.extractall(root, **options)
    return root


@contextmanager
def opened(path):
    table = tools.table()
    assert table.open(str(path))
    try:
        yield table
    finally:
        assert table.close()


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
