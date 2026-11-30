# SPDX-License-Identifier: LGPL-3.0-or-later
"""Read a held MeasurementSet through the installed Python MS tool."""

import hashlib
import json
from pathlib import Path
import shutil
import sys
import tarfile

import pytest

from casars import tools


TRIAL = (
    Path(__file__).resolve().parents[4]
    / "libs/casacore/casa-ms/tests/fixtures/ms_trial"
)


def unpack(directory, name):
    with tarfile.open(TRIAL / f"{name}.tgz") as archive:
        options = {"filter": "data"} if sys.version_info >= (3, 12) else {}
        archive.extractall(directory, **options)
    return directory / name


def tree_digests(root):
    return {
        path.relative_to(root): hashlib.sha256(path.read_bytes()).hexdigest()
        for path in root.rglob("*")
        if path.is_file()
    }


def verify_trial_summary(record, scan_id, state_id):
    assert record["numrecords"] == 120
    assert record["timeref"] == "UTC"
    assert record["IntegrationTime"] == pytest.approx(120)
    assert record["nfields"] == 1
    assert record["field_0"]["direction"]["refer"] == "J2000"
    scan, = record[f"scan_{scan_id}"].values()
    assert scan["scanId"] == scan_id
    assert scan["StateId"] == state_id
    assert scan["nRow"] == 120
    assert scan["IntegrationTime"] == pytest.approx(10)
    assert list(scan["SpwIds"]) == [0]


def test_ms_summary_lifecycle_and_typed_msv4_refusals(tmp_path):
    native = unpack(tmp_path, "ms_trial.ms")
    store = unpack(tmp_path, "ms_trial.ps.zarr")
    persisted = tree_digests(store)
    ms = tools.ms()
    assert ms.name() == "none" and not ms.iswritable()
    assert ms.summary() == {}

    table = tools.table()
    assert table.open(str(native))
    state_id = int(table.getcell("STATE_ID", 0))
    table.close()
    assert ms.open(str(native), nomodify=True)
    assert ms.name() == str(native) and not ms.iswritable()
    native_record = ms.summary()
    verify_trial_summary(native_record, 1, state_id)
    assert ms.close()

    assert ms.open(str(store), nomodify=True)
    assert ms.name() == str(store) and not ms.iswritable()
    record = ms.summary()
    verify_trial_summary(record, 1, -1)
    for key in ("BeginTime", "EndTime"):
        assert record[key] == pytest.approx(native_record[key], abs=1e-11, rel=0)
    for operation in (
        lambda: ms.getdata(["data"]),
        lambda: ms.msselect({"scan": "1"}),
        lambda: ms.nrow(),
        lambda: ms.uvsub(),
    ):
        with pytest.raises(NotImplementedError, match=r"MSv4.*#1055"):
            operation()

    output = tmp_path / "summary.txt"
    with pytest.raises(NotImplementedError, match=r"ms.summary.*MSv4"):
        ms.summary(listfile=str(output))
    assert not output.exists()
    output.write_text("keep this report")
    with pytest.raises(NotImplementedError, match=r"ms.summary.*MSv4"):
        ms.summary(listfile=str(output), overwrite=True)
    assert output.read_text() == "keep this report"
    assert ms.close() and not ms.close()
    assert ms.name() == "none" and ms.summary() == {}

    for controls in ({"nomodify": False}, {"lock": True}, {"check": True}):
        with pytest.raises(NotImplementedError, match=r"ms.open.*MSv4"):
            ms.open(str(store), **controls)
        assert not ms.close()
    assert tree_digests(store) == persisted


def change_scan_name(store, number):
    coordinate, = store.glob("*/scan_name")
    metadata = coordinate / "zarr.json"
    layout = json.loads(metadata.read_text())
    assert layout["chunk_grid"]["configuration"]["chunk_shape"] == layout["shape"]
    assert layout["codecs"][0]["name"] == "bytes"
    width = layout["data_type"]["configuration"]["length_bytes"]
    encoded = str(number).encode("utf-32-le")
    assert len(encoded) <= width
    layout["codecs"] = layout["codecs"][:1]
    metadata.write_text(json.dumps(layout))
    (coordinate / "c/0").write_bytes(encoded.ljust(width, b"\0") * layout["shape"][0])


def test_ms_summary_refuses_replacement_until_reopened(tmp_path):
    original = unpack(tmp_path, "ms_trial.ps.zarr")
    next_store = tmp_path / "next.ps.zarr"
    shutil.copytree(original, next_store)
    change_scan_name(next_store, 9)
    before = tree_digests(original)
    replacement_before = tree_digests(next_store)

    ms = tools.ms()
    assert ms.open(str(original))
    verify_trial_summary(ms.summary(), 1, -1)
    displaced = tmp_path / "displaced.ps.zarr"
    original.rename(displaced)
    next_store.rename(original)
    with pytest.raises(RuntimeError, match="MSv4 directory changed"):
        ms.summary()
    with pytest.raises(RuntimeError, match="MSv4 directory changed"):
        ms.metadata()
    assert ms.name() == str(original)
    assert ms.done()

    assert ms.open(str(original))
    report = ms.summary()
    verify_trial_summary(report, 9, -1)
    assert "scan_1" not in report
    assert ms.close()
    assert tree_digests(displaced) == before
    assert tree_digests(original) == replacement_before


def test_ms_metadata_keeps_the_original_msv4_attachment_after_parent_rebind(tmp_path):
    original = unpack(tmp_path, "ms_trial.ps.zarr")
    second = tmp_path / "second.ps.zarr"
    shutil.copytree(original, second)
    change_scan_name(second, 9)
    originals = tree_digests(original), tree_digests(second)
    ms = tools.ms()
    standalone = tools.msmetadata()
    assert ms.open(str(original)) and standalone.open(str(original))
    metadata = ms.metadata(cachesize=0)
    assert isinstance(metadata, tools.msmetadata)
    assert metadata.name() == standalone.name() == str(original)
    assert metadata.fieldnames() == standalone.fieldnames()
    assert metadata.timesforscan(1).tolist() == standalone.timesforscan(1).tolist()
    assert metadata.nrows() == standalone.nrows() == 120.0
    assert ms.close()
    assert metadata.scannumbers().tolist() == [1]

    assert ms.open(str(second))
    newer = ms.metadata()
    assert newer.name() == str(second)
    assert newer.scannumbers().tolist() == [9]
    assert metadata.scannumbers().tolist() == [1]
    assert newer.done()
    verify_trial_summary(ms.summary(), 9, -1)
    assert metadata.done() and standalone.done() and ms.done()
    assert (tree_digests(original), tree_digests(second)) == originals


def test_ms_metadata_refuses_a_retargeted_msv4_alias_until_parent_reopens(tmp_path):
    original = unpack(tmp_path, "ms_trial.ps.zarr")
    replacement = tmp_path / "replacement.ps.zarr"
    shutil.copytree(original, replacement)
    change_scan_name(replacement, 9)
    alias = tmp_path / "selected.ps.zarr"
    alias.symlink_to(original, target_is_directory=True)
    ms = tools.ms()
    assert ms.open(str(alias))
    old = ms.metadata()
    assert old.name() == str(alias)
    assert old.scannumbers().tolist() == [1]

    alias.unlink()
    alias.symlink_to(replacement, target_is_directory=True)
    with pytest.raises(RuntimeError, match="MSv4 catalogue directory changed"):
        ms.metadata()
    with pytest.raises(RuntimeError, match="MSv4 catalogue directory changed"):
        old.scannumbers()
    assert ms.open(str(alias))
    new = ms.metadata()
    assert new.name() == str(alias)
    assert new.scannumbers().tolist() == [9]
    assert old.done() and new.done() and ms.done()


def test_ms_summary_reads_nested_coords_and_weights_together(tmp_path):
    store = unpack(tmp_path, "ms_trial.ps.zarr")
    ms = tools.ms()
    assert ms.open(str(store))
    verify_trial_summary(ms.summary(), 1, -1)
    change_scan_name(store, 9)
    weights, = store.glob("*/WEIGHT")
    chunks = [chunk for chunk in (weights / "c/0").rglob("*") if chunk.is_file()]
    assert len(chunks) == 2
    for chunk in chunks:
        chunk.unlink()
    persisted = tree_digests(store)

    fresh = tools.ms()
    assert fresh.open(str(store))
    for attached in (ms, fresh):
        report = attached.summary()
        assert report["numrecords"] == 70
        assert "scan_1" not in report
        scan, = report["scan_9"].values()
        assert scan["scanId"] == 9 and scan["nRow"] == 70
        assert scan["StateId"] == -1
        assert attached.close()
    assert tree_digests(store) == persisted


def test_ms_empty_history_calls_follow_attachment_format(tmp_path):
    native = unpack(tmp_path, "ms_trial.ms")
    store = unpack(tmp_path, "ms_trial.ps.zarr")
    persisted = tree_digests(store)
    ms = tools.ms()
    assert ms.writehistory() is False
    assert ms.writehistory_batch() is False
    assert ms.open(str(store))
    with pytest.raises(NotImplementedError, match=r"MSv4.*#1055"):
        ms.writehistory()
    with pytest.raises(NotImplementedError, match=r"MSv4.*#1055"):
        ms.writehistory_batch()
    assert ms.open(str(native))
    assert ms.writehistory() is False
    assert ms.writehistory_batch() is False
    assert ms.close()
    assert ms.writehistory() is False
    assert ms.writehistory_batch() is False
    assert tree_digests(store) == persisted


def test_ms_summary_refuses_colliding_scans_from_two_sessions(tmp_path):
    store = unpack(tmp_path, "ms_trial.ps.zarr")
    source, = store.glob("*/WEIGHT")
    second = store / "second_session"
    shutil.copytree(source.parent, second)
    metadata = second / "zarr.json"
    layout = json.loads(metadata.read_text())
    layout["attributes"]["observation_info"]["project_UID"] = "second_observation"
    metadata.write_text(json.dumps(layout))

    ms = tools.ms()
    assert ms.open(str(store))
    with pytest.raises(NotImplementedError, match="scan number shared by distinct.*sessions"):
        ms.summary()
    assert ms.close()
