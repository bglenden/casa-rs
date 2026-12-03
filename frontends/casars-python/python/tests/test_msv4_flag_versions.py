# SPDX-License-Identifier: LGPL-3.0-or-later
"""Public MSv4 flag versions keep snapshots and observation data independent."""

import json
import shutil

import numpy as np
import pytest

from casars import tasks
from casars.tools import table

from test_flagdata_formats import digests
from test_msexplore_formats import trial_store


def current_flags(store, path):
    tasks.msconvert(vis=store, outputvis=path, datagroups=["base"], outformat="msv2")
    reader = table()
    assert reader.open(str(path))
    try:
        order = np.lexsort((reader.getcol("ANTENNA2"), reader.getcol("ANTENNA1"), reader.getcol("TIME")))
        return reader.getcol("FLAG")[..., order]
    finally:
        assert reader.close()


def test_named_msv4_flags_restore_and_remain_independent(tmp_path):
    store = trial_store(tmp_path, "ms_trial.ps.zarr")
    dataset = next(child for child in store.iterdir() if (child / "FLAG").is_dir())
    shared = {name: digests(dataset / name) for name in ("VISIBILITY", "WEIGHT", "UVW")}
    original = current_flags(store, tmp_path / "original.ms")
    tasks.flagmanager(vis=store, mode="save", versionname="edited", comment="before edits")
    groups = json.loads((dataset / "zarr.json").read_text())["attributes"]["data_groups"]
    saved = groups["flagversion_edited"]
    assert saved["flag"] != groups["base"]["flag"]
    root_cache = json.loads((store / "zarr.json").read_text())["consolidated_metadata"]["metadata"]
    assert root_cache[dataset.name]["attributes"]["data_groups"]["flagversion_edited"] == saved
    assert root_cache[f"{dataset.name}/{saved['flag']}"]["data_type"] == "bool"
    for role in ("correlated_data", "weight", "uvw", "field_and_source"):
        assert saved[role] == groups["base"][role]
    snapshot = digests(dataset / saved["flag"])

    tasks.flagdata(vis=str(store), mode="manual", action="apply", spw="0:1", flagbackup=False)
    tasks.flagdata(vis=str(store), mode="unflag", action="apply", spw="0:2", flagbackup=False)
    edited = current_flags(store, tmp_path / "edited.ms")
    assert np.count_nonzero(edited & ~original) > 0
    assert np.count_nonzero(original & ~edited) > 0
    np.testing.assert_array_equal(edited[:, 0, :], original[:, 0, :])
    assert digests(dataset / saved["flag"]) == snapshot
    tasks.flagmanager(vis=store, mode="save", versionname="edited", comment="after edits")

    listed = tasks.flagmanager(vis=store, mode="list")
    assert listed["MS"] == str(store)
    assert listed[1] == {"name": "edited", "comment": "after edits"}
    backup = listed[0]["name"]
    assert backup.startswith("edited.old.")
    assert listed[0]["comment"] == "before edits"
    tasks.flagmanager(vis=store, mode="rename", oldname=backup, versionname="original", comment="renamed")
    assert tasks.flagmanager(vis=store, mode="list")[0] == {"name": "original", "comment": "renamed"}

    tasks.flagmanager(vis=store, mode="restore", versionname="original", merge="replace")
    np.testing.assert_array_equal(current_flags(store, tmp_path / "restored.ms"), original)
    tasks.flagmanager(vis=store, mode="restore", versionname="edited", merge="or")
    np.testing.assert_array_equal(current_flags(store, tmp_path / "union.ms"), original | edited)
    tasks.flagmanager(vis=store, mode="restore", versionname="original", merge="and")
    np.testing.assert_array_equal(current_flags(store, tmp_path / "intersection.ms"), original)
    tasks.flagmanager(vis=store, mode="restore", versionname="edited", merge="and")
    np.testing.assert_array_equal(current_flags(store, tmp_path / "intersection2.ms"), original & edited)

    dataset_header = dataset / "zarr.json"
    document = json.loads(dataset_header.read_text())
    groups = document["attributes"]["data_groups"]
    groups["retained_alias"] = groups["flagversion_edited"].copy()
    retained_flag = dataset / groups["retained_alias"]["flag"]
    retained = digests(retained_flag)
    dataset_header.write_text(json.dumps(document))
    tasks.flagmanager(vis=store, mode="delete", versionname="original")
    tasks.flagmanager(vis=store, mode="delete", versionname="edited")
    assert tasks.flagmanager(vis=store, mode="list") == {"MS": str(store)}
    assert not (dataset / saved["flag"] / "zarr.json").exists()
    root_cache = json.loads((store / "zarr.json").read_text())["consolidated_metadata"]["metadata"]
    assert f"{dataset.name}/{saved['flag']}" not in root_cache
    assert digests(retained_flag) == retained
    assert {name: digests(dataset / name) for name in shared} == shared
    before = digests(store)
    with pytest.raises((ValueError, RuntimeError), match="no complete flag version"):
        tasks.flagmanager(vis=store, mode="restore", versionname="original")
    assert digests(store) == before


def test_later_partition_refusal_preserves_existing_snapshot_and_active_flags(tmp_path):
    store = trial_store(tmp_path, "ms_trial.ps.zarr")
    first = store / "ms_trial_0"
    second = store / "ms_trial_1"
    shutil.copytree(first, second)
    tasks.flagmanager(vis=store, mode="save", versionname="original", comment="keep this version")
    expected = tasks.flagmanager(vis=store, mode="list")

    header = second / "FLAG" / "zarr.json"
    previous_header = header.read_bytes()
    document = json.loads(previous_header)
    document["data_type"] = "uint8"
    document["fill_value"] = 0
    header.write_text(json.dumps(document))
    before = digests(store)
    with pytest.raises((ValueError, RuntimeError), match="boolean flags"):
        tasks.flagmanager(vis=store, mode="save", versionname="original")
    assert digests(store) == before
    with pytest.raises((ValueError, RuntimeError), match="boolean flags"):
        tasks.flagmanager(vis=store, mode="restore", versionname="original")
    assert digests(store) == before
    assert tasks.flagmanager(vis=store, mode="list") == expected

    header.write_bytes(previous_header)
    tasks.flagmanager(vis=store, mode="restore", versionname="original")
    assert tasks.flagmanager(vis=store, mode="list") == expected
