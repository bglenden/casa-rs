# SPDX-License-Identifier: LGPL-3.0-or-later
"""Exercise the plain summary of both stored observation formats."""

import json
from pathlib import Path
import sys
import tarfile

import numpy as np
import pytest

from casars import tasks
from casars.tools import table


TRIAL = (
    Path(__file__).resolve().parents[4]
    / "libs/casacore/casa-ms/tests/fixtures/ms_trial"
)


def trial_store(directory, name):
    with tarfile.open(TRIAL / f"{name}.tgz") as archive:
        options = {"filter": "data"} if sys.version_info >= (3, 12) else {}
        archive.extractall(directory, **options)
    return directory / name


def plain_summary(path):
    result = tasks.msexplore(vis=path, preset="none", format="json")
    assert result.successful, result.describe()
    return result.value


def test_plain_msexplore_preserves_msv2_native_state_ids(tmp_path):
    path = trial_store(tmp_path, "ms_trial.ms")
    reader = table()
    assert reader.open(str(path))
    native_state = int(reader.getcell("STATE_ID", 0))
    scan = int(reader.getcell("SCAN_NUMBER", 0))
    reader.close()

    assert reader.open(str(path / "STATE"), nomodify=False)
    duplicate = reader.nrows()
    cells = {name: reader.getcell(name, native_state) for name in reader.colnames()}
    assert reader.addrows(1)
    for name, value in cells.items():
        assert reader.putcell(name, duplicate, value)
    reader.close()

    assert reader.open(str(path), nomodify=False)
    assert reader.putcell("STATE_ID", 0, duplicate)
    reader.close()

    summary = plain_summary(path)
    assert summary["measurement_set"]["row_count"] == 120
    groups = [item for item in summary["scans"] if item["scan_number"] == scan]
    assert {state for item in groups for state in item["state_ids"]} == {native_state, duplicate}
    assert {intent for item in groups for intent in item["scan_intents"]} == {cells["OBS_MODE"]}


def test_plain_msexplore_counts_sparse_msv4_acquisitions(tmp_path):
    source = trial_store(tmp_path, "ms_trial.ps.zarr")
    path = tmp_path / "sparse.ps.zarr"
    result = tasks.msconvert(
        vis=source,
        outputvis=path,
        outformat="msv4",
        withpointing=False,
        codec="none",
        chunks=[0, 0, 0, 0],
    )
    assert result.successful, result.describe()
    dataset, = path.glob("*/WEIGHT")
    weight_chunk = dataset / "c/0/0/0/0"
    flag_chunk = dataset.parent / "FLAG/c/0/0/0/0"
    layout = json.loads((dataset / "zarr.json").read_text())
    assert layout["shape"] == [12, 10, 8, 4]
    assert [codec["name"] for codec in layout["codecs"]] == ["bytes"]
    weights = np.fromfile(weight_chunk, dtype="<f4").reshape(layout["shape"])
    flags = np.fromfile(flag_chunk, dtype="bool").reshape(layout["shape"])
    assert np.isfinite(weights[0, :3]).all()
    weights[0, 0] = np.nan  # A grid cell with no acquisition.
    weights[0, 1] = 0  # A stored acquisition with all weights zero.
    weights[0, 2] = 0
    weights[0, 2, -1, -1] = 0.125  # A stored acquisition with spectral weights.
    flags[0, :3] = True
    weights.tofile(weight_chunk)
    flags.tofile(flag_chunk)
    exposure_chunk = dataset.parent / "EFFECTIVE_INTEGRATION_TIME/c/0/0"
    exposure = np.fromfile(exposure_chunk, dtype="<f8").reshape(layout["shape"][:2])
    exposure[0, 0] = np.nan
    exposure.tofile(exposure_chunk)

    summary = plain_summary(path)
    assert summary["measurement_set"]["row_count"] == 119
    assert summary["measurement_set"]["time_reference"] == "UTC"
    assert sum(item["row_count"] for item in summary["scans"]) == 119
    assert all(item["array_id"] == -1 and item["state_ids"] == [] for item in summary["scans"])
    assert {intent for item in summary["scans"] for intent in item["scan_intents"]} == {
        "TARGET.ON_SOURCE"
    }
    assert summary["observations"][0]["release_date_mjd_seconds"] == 0.0
    assert summary["observations"][0]["start_mjd_seconds"] is None
    with pytest.raises(tasks.TaskParameterError, match="parameter 'vis'.*unselected summary"):
        tasks.msexplore(vis=path, preset="none", field="0")
