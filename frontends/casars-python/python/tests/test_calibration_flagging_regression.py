# SPDX-License-Identifier: LGPL-3.0-or-later
"""Check flagging on persisted gain and temperature tables against CASA."""

from contextlib import closing
import json
from pathlib import Path
from shutil import copytree
import sys
import tarfile

import numpy as np
import pytest

from casars import tasks, tools


@pytest.fixture(scope="module")
def flagging_reference(tmp_path_factory):
    root = tmp_path_factory.mktemp("casa-calibration-flagging")
    fixture = Path(__file__).parent / "data/casa_calibration_flagging.tar.xz"
    with tarfile.open(fixture) as archive:
        options = {"filter": "data"} if sys.version_info >= (3, 12) else {}
        archive.extractall(root, **options)
    return root


def columns(path, data_column):
    with closing(tools.table()) as table:
        assert table.open(str(path))
        return {key: table.getcol(key) for key in ("FLAG", "ANTENNA1", "TIME", data_column)}


def assert_report(actual, expected, case):
    if case != "rflag-diagnostics" or not expected.get("nreport", 0):
        actual = json.loads(json.dumps(actual, default=lambda value: value.tolist()))
        assert actual == expected
        return
    assert actual.keys() == expected.keys()
    assert actual["type"] == expected["type"]
    assert actual["nreport"] == expected["nreport"]
    predicted, actual_report = expected["report0"], actual["report0"]
    assert actual_report.keys() == predicted.keys()
    for key in ("type", "name"):
        assert actual_report[key] == predicted[key]
    for key in ("timedev", "freqdev"):
        np.testing.assert_allclose(actual_report[key], np.asarray(predicted[key]).reshape(-1, 3),
                                   rtol=1e-3, atol=1e-9, err_msg=key)


def assert_planted_selection(case, before, actual):
    flags = before["FLAG"].copy()
    if case == "manual":
        flags[:, 2:4, before["ANTENNA1"] == 1] = True
    elif case == "clip":
        flags[0, [0, 2], :] = True
    elif case == "extend-polarization":
        flags[:] = flags.any(axis=0)
    elif case in {"preview", "summary", "rflag-diagnostics", "rflag-other-plane"}:
        pass
    elif case in {"rflag-narrow", "rflag-wide"}:
        radius = 2 if case == "rflag-narrow" else 4
        flags[0, 4, 4 - radius:5 + radius] = True
    else:
        return
    np.testing.assert_array_equal(actual, flags)


@pytest.mark.parametrize("family", ["bandpass", "tsys"])
@pytest.mark.parametrize("case", [
    "manual", "negated-selection", "preview", "unflag", "summary", "clip",
    "clip-imaginary", "quack", "extend-polarization", "extend-frequency", "tfcrop", "backup",
    "rflag-narrow", "rflag-wide", "rflag-other-plane", "rflag-diagnostics",
])
def test_calibration_flags_match_casa(tmp_path, flagging_reference, monkeypatch, family, case):
    monkeypatch.chdir(tmp_path)
    path = tmp_path / "input.cal"
    with np.load(flagging_reference / f"{family}-{case}.npz") as reference:
        metadata = json.loads(str(reference["metadata"]))
        copytree(flagging_reference / metadata["input"], path)
        before = columns(path, metadata["column"])
        options = {"flagbackup": False} | metadata["settings"]
        report = tasks.flagdata(str(path), **options)
        after = columns(path, metadata["column"])
        np.testing.assert_array_equal(after["FLAG"], reference["flags"])
        for key in before.keys() - {"FLAG"}:
            np.testing.assert_array_equal(after[key], before[key], err_msg=key)
        assert_report(report, metadata["report"], case)
        assert_planted_selection(case, before, after["FLAG"])
        if case == "backup":
            assert np.any(after["FLAG"] != before["FLAG"])
            tasks.flagmanager(str(path), mode="restore", versionname="flagdata_1")
            restored = columns(path, metadata["column"])
            np.testing.assert_array_equal(restored["FLAG"], before["FLAG"])
