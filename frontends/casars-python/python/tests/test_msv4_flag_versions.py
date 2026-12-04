# SPDX-License-Identifier: LGPL-3.0-or-later
"""Public MSv4 flag versions keep snapshots and observation data independent."""

import json
import os
import shutil

import numpy as np
import pytest

from casars import tasks
from casars.tools import table

from test_flagdata_formats import digests
from test_msexplore_formats import trial_store


def current_flags(store, path):
    tasks.msconvert(vis=store, outputvis=path, datagroups=["base"], outformat="msv2")
    return ordered_columns(path, ("FLAG",))["FLAG"]


def ordered_columns(path, names):
    reader = table()
    assert reader.open(str(path))
    try:
        order = np.lexsort((reader.getcol("ANTENNA2"), reader.getcol("ANTENNA1"), reader.getcol("TIME")))
        return {name: reader.getcol(name)[..., order] for name in names}
    finally:
        assert reader.close()


def flag_changing_calibration_args(tmp_path, store, task_name):
    if task_name == "applycal":
        gains = str(tmp_path / "flagged.cal")
        tasks.gaincal(
            vis=store, caltable=gains, solint="60s", refant="0", smodel=[1.0, 0.0, 0.0, 0.0],
        )
        writer = table()
        assert writer.open(gains, nomodify=False)
        try:
            assert writer.putcol("FLAG", np.ones_like(writer.getcol("FLAG")))
        finally:
            assert writer.close()
        return {"gaintable": [gains]}
    # Reject every fitted weight for these data, generating new flags.
    return {"datacolumn": "data", "wtrange": [1e20, 1e21]}


@pytest.mark.parametrize("task_name", ["applycal", "statwt"])
def test_calibration_default_flag_backup_restores_the_pre_task_flags(tmp_path, task_name):
    store = trial_store(tmp_path, "ms_trial.ps.zarr")
    original = current_flags(store, tmp_path / "original.ms")
    assert (~original).any()
    kwargs = flag_changing_calibration_args(tmp_path, store, task_name)
    run = getattr(tasks, task_name)
    run(vis=store, **kwargs)
    edited = current_flags(store, tmp_path / "edited.ms")
    assert (edited & ~original).any()
    assert not (original & ~edited).any()

    run(vis=store, **kwargs)
    listed = tasks.flagmanager(vis=store, mode="list")
    assert {entry["name"] for key, entry in listed.items() if key != "MS"} == {
        f"{task_name}_1", f"{task_name}_2",
    }

    tasks.flagmanager(vis=store, mode="restore", versionname=f"{task_name}_1", merge="replace")
    np.testing.assert_array_equal(current_flags(store, tmp_path / "restored.ms"), original)
    tasks.flagmanager(vis=store, mode="restore", versionname=f"{task_name}_2", merge="replace")
    np.testing.assert_array_equal(current_flags(store, tmp_path / "restored_later.ms"), edited)

    tasks.flagmanager(vis=store, mode="restore", versionname=f"{task_name}_1", merge="replace")
    run(vis=store, flagbackup=False, **kwargs)
    np.testing.assert_array_equal(current_flags(store, tmp_path / "no_backup.ms"), edited)
    assert tasks.flagmanager(vis=store, mode="list") == listed


@pytest.mark.skipif(os.geteuid() == 0, reason="requires directory permissions to restrict writes")
@pytest.mark.parametrize("task_name", ["applycal", "statwt"])
def test_failed_calibration_backup_leaves_the_observation_untouched(tmp_path, task_name):
    store = trial_store(tmp_path, "ms_trial.ps.zarr")
    kwargs = flag_changing_calibration_args(tmp_path, store, task_name)
    before = digests(store)
    # Block creation of the backup array while leaving the original flag and
    # weight arrays and their chunk directories writable.
    dataset = store / "ms_trial_0"
    permissions = dataset.stat().st_mode
    dataset.chmod(0o555)
    try:
        with pytest.raises(tasks.TaskExecutionError, match="[Pp]ermission denied") as failure:
            getattr(tasks, task_name)(vis=store, **kwargs)
        if task_name == "applycal":
            assert failure.value.completion.parameter == "flagbackup"
    finally:
        dataset.chmod(permissions)
    assert digests(store) == before
    assert tasks.flagmanager(vis=store, mode="list") == {"MS": str(store)}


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

    group = json.loads((second / "zarr.json").read_text())["attributes"]["data_groups"]
    snapshot_header = second / group["flagversion_original"]["flag"] / "zarr.json"
    snapshot_header.rename(tmp_path / "removed-flag-header.json")
    before = digests(store)
    with pytest.raises(tasks.TaskExecutionError, match="missing flag array header"):
        tasks.flagmanager(vis=store, mode="rename", oldname="original", versionname="new")
    assert digests(store) == before


def test_restore_refuses_to_overwrite_a_different_snapshot_used_as_active_flags(tmp_path):
    store = trial_store(tmp_path, "ms_trial.ps.zarr")
    dataset = store / "ms_trial_0"
    tasks.flagmanager(vis=store, mode="save", versionname="original")
    tasks.flagdata(vis=str(store), mode="manual", action="apply", spw="0:1", flagbackup=False)
    tasks.flagmanager(vis=store, mode="save", versionname="edited")
    header = dataset / "zarr.json"
    document = json.loads(header.read_text())
    groups = document["attributes"]["data_groups"]
    groups["base"]["flag"] = groups["flagversion_original"]["flag"]
    header.write_text(json.dumps(document))
    before = digests(store)
    with pytest.raises(RuntimeError, match="active flags share an array with snapshot"):
        tasks.flagmanager(vis=store, mode="restore", versionname="edited")
    assert digests(store) == before


def test_save_retires_inline_caches_that_miss_a_live_data_group_array(tmp_path):
    store = trial_store(tmp_path, "ms_trial.ps.zarr")
    before = current_flags(store, tmp_path / "before.ms")
    dataset = store / "ms_trial_0"
    header = dataset / "zarr.json"
    document = json.loads(header.read_text())
    document["attributes"]["data_groups"]["base"]["flag"] = "NEW_FLAG"
    (dataset / "FLAG").rename(dataset / "NEW_FLAG")
    header.write_text(json.dumps(document))

    tasks.flagmanager(vis=store, mode="save", versionname="original")
    for location in (store / "zarr.json", header):
        assert "consolidated_metadata" not in json.loads(location.read_text())
    tasks.flagdata(vis=str(store), mode="manual", action="apply", spw="0:1", flagbackup=False)
    assert np.count_nonzero(current_flags(store, tmp_path / "edited.ms") & ~before) > 0
    tasks.flagmanager(vis=store, mode="restore", versionname="original")
    np.testing.assert_array_equal(current_flags(store, tmp_path / "restored.ms"), before)


@pytest.mark.parametrize("mode", ("manual", "list"))
def test_flagdata_default_creates_one_restorable_snapshot(tmp_path, mode):
    store = trial_store(tmp_path, "ms_trial.ps.zarr")
    dataset = store / "ms_trial_0"
    original = current_flags(store, tmp_path / "original.ms")
    groups = json.loads((dataset / "zarr.json").read_text())["attributes"]["data_groups"]
    shared = [groups["base"][role] for role in ("correlated_data", "weight", "uvw", "field_and_source")]
    before = {name: digests(dataset / name) for name in shared}
    tasks.flagmanager(vis=store, mode="save", versionname="flagdata_2", comment="keep")

    if mode == "list":
        args = dict(inpfile=["mode='manual' spw='0:1'", "mode='unflag' spw='0:2'"])
    else:
        args = dict(spw="0:1")
    tasks.flagdata(vis=store, mode=mode, **args)

    listed = tasks.flagmanager(vis=store, mode="list")
    versions = {item["name"]: item["comment"] for key, item in listed.items() if key != "MS"}
    assert set(versions) == {"flagdata_1", "flagdata_2"}
    assert versions["flagdata_1"].startswith("Flags autosave on ")
    assert versions["flagdata_2"] == "keep"
    edited = current_flags(store, tmp_path / "edited.ms")
    assert np.count_nonzero(edited[:, 1, :] & ~original[:, 1, :]) > 0
    if mode == "list":
        assert np.count_nonzero(original[:, 2, :] & ~edited[:, 2, :]) > 0
        unchanged = [0, 3, 4, 5, 6, 7]
    else:
        unchanged = [0, 2, 3, 4, 5, 6, 7]
    np.testing.assert_array_equal(edited[:, unchanged, :], original[:, unchanged, :])
    assert not store.with_name(store.name + ".flagversions").exists()

    tasks.flagmanager(vis=store, mode="restore", versionname="flagdata_1", merge="replace")
    np.testing.assert_array_equal(current_flags(store, tmp_path / "restored.ms"), original)
    assert {name: digests(dataset / name) for name in shared} == before


def test_flagdata_only_writes_a_snapshot_on_default_mutating_apply(tmp_path):
    store = trial_store(tmp_path, "ms_trial.ps.zarr")
    before = digests(store)
    for kwargs in (
        dict(mode="manual", action="calculate", spw="0:1"),
        dict(mode="summary"),
        dict(mode="list", inpfile=["mode='summary'"]),
    ):
        tasks.flagdata(vis=store, **kwargs)
        assert digests(store) == before

    with pytest.raises(RuntimeError, match="(?i)field|zero rows"):
        tasks.flagdata(vis=store, field="missing_field")
    assert digests(store) == before

    tasks.flagdata(vis=store, flagbackup=False, spw="0:1")
    assert digests(store) != before
    assert tasks.flagmanager(vis=store, mode="list") == {"MS": str(store)}


@pytest.mark.parametrize("mode", ("clip", "list"))
def test_flagdata_backup_refuses_separate_flags_before_any_agent_mutates(tmp_path, mode):
    store = trial_store(tmp_path, "ms_trial.ps.zarr")
    dataset = store / "ms_trial_0"
    header = dataset / "zarr.json"
    document = json.loads(header.read_text())
    groups = document["attributes"]["data_groups"]
    groups["corrected"] = dict(groups["base"], flag="FLAG_CORRECTED")
    shutil.copytree(dataset / "FLAG", dataset / "FLAG_CORRECTED")
    header.write_text(json.dumps(document))
    before = digests(store)
    corrected = digests(dataset / "FLAG_CORRECTED")

    if mode == "list":
        options = dict(inpfile=[
            "mode='manual' spw='0:1'",
            "mode='clip' datacolumn='corrected' clipminmax=[0,0] clipoutside=True",
        ])
    else:
        options = dict(datacolumn="corrected", clipminmax=[0, 0], clipoutside=True)
    with pytest.raises(tasks.TaskParameterError, match="separate flag array FLAG_CORRECTED") as failure:
        tasks.run("flagdata", vis=store, mode=mode, **options)
    assert failure.value.completion.parameter == "flagbackup"
    assert digests(store) == before

    # The same store can safely snapshot a write to the active base flags.
    tasks.flagdata(vis=store, mode="manual", spw="0:1")
    assert digests(dataset / "FLAG_CORRECTED") == corrected
    versions = tasks.flagmanager(vis=store, mode="list")
    assert set(versions) == {"MS", 0}
    assert versions[0]["name"] == "flagdata_1"

    tasks.flagdata(vis=store, mode=mode, flagbackup=False, **options)
    assert digests(dataset / "FLAG_CORRECTED") != corrected
    assert tasks.flagmanager(vis=store, mode="list") == versions


def test_flagdata_failed_backup_preserves_flags_and_existing_snapshot(tmp_path):
    store = trial_store(tmp_path, "ms_trial.ps.zarr")
    dataset = store / "ms_trial_0"
    tasks.flagmanager(vis=store, mode="save", versionname="existing")
    header = dataset / "zarr.json"
    document = json.loads(header.read_text())
    groups = document["attributes"]["data_groups"]
    groups["base"]["flag"] = groups["flagversion_existing"]["flag"]
    header.write_text(json.dumps(document))
    before = digests(store)

    for backup, error in ((True, ValueError), (False, RuntimeError)):
        with pytest.raises(error, match="active flags share an array with snapshot"):
            tasks.flagdata(vis=store, mode="manual", spw="0:1", flagbackup=backup)
        assert digests(store) == before
    assert tasks.flagmanager(vis=store, mode="list")[0]["name"] == "existing"


@pytest.mark.parametrize("outformat", ["msv2", "msv4"])
def test_conversion_carries_current_observation_and_reports_snapshot_loss(tmp_path, outformat):
    store = trial_store(tmp_path, "ms_trial.ps.zarr")
    original = tmp_path / "original.ms"
    tasks.msconvert(vis=store, outputvis=original, outformat="msv2")
    names = ("DATA", "FLAG", "WEIGHT", "UVW")
    expected = ordered_columns(original, names)
    assert (~expected["FLAG"][:, 1, :]).any()
    expected["FLAG"][:, 1, :] = True
    tasks.flagmanager(vis=store, mode="save", versionname="original", comment="pre-edit flags")
    tasks.flagdata(vis=str(store), mode="manual", action="apply", spw="0:1", flagbackup=False)
    source_digests = digests(store)

    suffix = ".ms" if outformat == "msv2" else ".ps.zarr"
    output = tmp_path / f"converted{suffix}"
    result = tasks.msconvert(vis=store, outputvis=output, outformat=outformat)
    assert result.successful, result.describe()
    assert "data group flagversion_original is not converted" in result.value["losses"]
    if outformat == "msv4":
        reopened = tmp_path / "reopened.ms"
        tasks.msconvert(vis=output, outputvis=reopened, outformat="msv2")
        output = reopened
    actual = ordered_columns(output, names)
    for name in names:
        np.testing.assert_array_equal(actual[name], expected[name], err_msg=name)

    explicit = tmp_path / f"explicit{suffix}"
    with pytest.raises((tasks.TaskExecutionError, tasks.TaskParameterError), match="flagversion|share"):
        tasks.msconvert(vis=store, outputvis=explicit, outformat=outformat, datagroups=["base", "flagversion_original"])
    assert not explicit.exists()
    if outformat == "msv4":
        with pytest.raises(tasks.TaskParameterError, match="flag snapshot flagversion_original"):
            tasks.msconvert(vis=store, outputvis=explicit, outformat=outformat, datagroups=["flagversion_original"])
        assert not explicit.exists()
    assert digests(store) == source_digests
    assert tasks.flagmanager(vis=store, mode="list")[0] == {"name": "original", "comment": "pre-edit flags"}


def test_default_msv2_conversion_still_refuses_unrecognized_group(tmp_path):
    store = trial_store(tmp_path, "ms_trial.ps.zarr")
    header = store / "ms_trial_0" / "zarr.json"
    metadata = json.loads(header.read_text())
    groups = metadata["attributes"]["data_groups"]
    groups["flagversion_foreign"] = groups["base"].copy()
    header.write_text(json.dumps(metadata))
    dest = tmp_path / "converted.ms"
    with pytest.raises((tasks.TaskExecutionError, tasks.TaskParameterError), match="flagversion_foreign has no MSv2 column"):
        tasks.msconvert(vis=store, outputvis=dest, outformat="msv2")
    assert not dest.exists()
