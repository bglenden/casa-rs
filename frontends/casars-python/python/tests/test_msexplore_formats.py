# SPDX-License-Identifier: LGPL-3.0-or-later
"""Exercise summaries and UV coverage of both stored observation formats."""

from datetime import datetime, timezone
import json
import os
from pathlib import Path
import shutil

import numpy as np
import pytest

from casars import tasks
from casars.tools import table
from _ms_fixtures import (
    FIXTURES,
    TRIAL,
    opened,
    put_zarr_metadata,
    read_columns,
    trial_store,
    uncompressed_trial_msv4,
    write_labels,
    write_raw_coordinate,
    zarr_metadata,
)


def plain_summary(path, **selection):
    result = tasks.msexplore(vis=path, preset="none", format="json", **selection)
    assert result.successful, result.describe()
    return result.value


@pytest.mark.parametrize(("suffix", "spw"), [("ms", "1"), ("ps.zarr", "0")])
@pytest.mark.parametrize("report_format", ["json", "text"])
def test_msexplore_plain_summary_file_preserves_result_and_output_contract(
    tmp_path, monkeypatch, capsys, suffix, spw, report_format
):
    fixtures = FIXTURES if suffix == "ms" else TRIAL
    path = trial_store(tmp_path, f"mssel_test_small.{suffix}", fixtures=fixtures)
    monkeypatch.chdir(tmp_path)
    Path("reports").mkdir()
    selection = {
        "selectdata": True,
        "field": "J1617-7717",
        "scan": "1",
        "timerange": "<2014/09/20/10:37:40.800000",
        "spw": spw,
    }
    for name, rows, controls in [("all", 1058, {}), ("selected", 161, selection)]:
        expected = plain_summary(path, **controls)
        assert expected["measurement_set"]["row_count"] == rows
        output = Path("reports") / f"{name}.{report_format}"
        args = dict(vis=path, preset="none", format=report_format, output=output, **controls)
        capsys.readouterr()
        completion = tasks.msexplore(**args)
        assert capsys.readouterr().out == ""
        assert completion.successful and completion.value == expected
        product, = completion.products
        assert product.id == "output" and product.resource_kind.name == "FILE"
        assert product.exists and Path(product.path) == tmp_path / output
        written = output.read_bytes()
        if report_format == "json":
            assert json.loads(written) == expected
        else:
            report = written.decode("utf-8")
            assert f"MeasurementSet Name:  {path}" in report
            assert f"Data records: {rows} " in report

        output.write_text("keep the previous report")
        with pytest.raises(tasks.TaskParameterError, match="refusing to overwrite existing output"):
            tasks.msexplore(**args)
        assert output.read_text() == "keep the previous report"
        if suffix == "ps.zarr":
            with pytest.raises(tasks.TaskParameterError, match="parameter 'scan'"):
                tasks.msexplore(**(args | {"scan": "invalid", "selectdata": True, "overwrite": True}))
            assert output.read_text() == "keep the previous report"
        assert tasks.msexplore(**args, overwrite=True).value == expected
        assert output.read_bytes() == written

    missing = Path("missing") / "summary"
    with pytest.raises(tasks.TaskExecutionError):
        tasks.msexplore(vis=path, preset="none", format=report_format, output=missing)
    assert not missing.parent.exists()


@pytest.mark.parametrize("action", ["flag", "unflag"])
@pytest.mark.parametrize("product", [None, "output", "flag_output"])
def test_msexplore_selected_edit_persists_samples_and_row_flags(tmp_path, action, product):
    path = trial_store(tmp_path, "ms_trial.ms")
    target = action == "flag"
    with opened(path, writable=True) as writer:
        scans = writer.getcol("SCAN_NUMBER")
        scans[:] = 1
        scans[:2] = 2
        flags = writer.getcol("FLAG")
        rows = writer.getcol("FLAG_ROW")
        # Row 0 needs only a row correction. Row 1 needs a sample edit too.
        flags[..., 0] = target
        flags[..., 1] = not target
        rows[:2] = not target
        for name, values in (("SCAN_NUMBER", scans), ("FLAG", flags), ("FLAG_ROW", rows)):
            assert writer.putcol(name, values)

    report = tmp_path / "edit.txt"
    outputs = {product: report} if product else {}
    tasks.msexplore(
        vis=path, scan="2", flag_action=action, flag_selected=True, flag_apply=True, **outputs
    )
    flags[..., :2] = target
    rows[:2] = target
    saved = read_columns(path, ["FLAG", "FLAG_ROW"])
    np.testing.assert_array_equal(saved["FLAG"], flags)
    np.testing.assert_array_equal(saved["FLAG_ROW"], rows)
    if product == "flag_output":
        preview = json.loads(report.read_text())
        assert preview["affected_rows"] == 2
        assert preview["affected_samples"] == flags[..., 1].size


@pytest.mark.parametrize("write_preview", [False, True])
def test_msexplore_selected_edit_requires_msv2(tmp_path, write_preview):
    path = trial_store(tmp_path, "ms_trial.ps.zarr")
    preview = tmp_path / "preview.json"
    outputs = {"flag_output": preview} if write_preview else {}
    with pytest.raises(tasks.TaskParameterError, match="flag editing requires MSv2"):
        tasks.msexplore(vis=path, flag_action="flag", flag_selected=True, flag_apply=True, **outputs)
    assert not preview.exists()


@pytest.mark.parametrize("failure", ["symlink", "hardlink", "missing", "plot"])
def test_msexplore_output_failures_leave_selected_flags_unchanged(tmp_path, failure):
    path = trial_store(tmp_path, "ms_trial.ms")
    before = read_columns(path, ["FLAG", "FLAG_ROW"])
    summary = tmp_path / "summary.txt"
    args = {"vis": path, "flag_action": "flag", "flag_selected": True, "flag_apply": True}
    if failure == "plot":
        # The edit leaves no points to plot. Rendering fails after preflight.
        with pytest.raises(tasks.TaskExecutionError, match="no unflagged visibility points"):
            tasks.msexplore(**args, preset="amplitude_vs_time", plot_output=tmp_path / "plot.txt")
    elif failure == "missing":
        with pytest.raises(tasks.TaskParameterError, match="cannot write flag output"):
            tasks.msexplore(**args, output=summary, flag_output=tmp_path / "missing" / "preview.json")
        assert not summary.exists()
    else:
        if os.name != "posix":
            pytest.skip("Unix file identity")
        alias = tmp_path / "alias"
        if failure == "symlink":
            alias.symlink_to(tmp_path, target_is_directory=True)
            alias = alias / summary.name
        else:
            summary.write_bytes(b"keep")
            alias.hardlink_to(summary)
        with pytest.raises(tasks.TaskParameterError, match="both name"):
            tasks.msexplore(**args, output=summary, flag_output=alias, overwrite=True)
        if failure == "hardlink":
            assert summary.read_bytes() == b"keep"
        else:
            assert not summary.exists()
    after = read_columns(path, before.keys())
    for name in before:
        np.testing.assert_array_equal(after[name], before[name])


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
    path = uncompressed_trial_msv4(tmp_path)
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
    info = zarr_metadata(dataset.parent)["attributes"]["observation_info"]
    date = datetime.fromisoformat(info["release_date"].removesuffix("Z"))
    mjd_origin = datetime(1858, 11, 17, tzinfo=timezone.utc)
    expected_date = (date.replace(tzinfo=timezone.utc) - mjd_origin).total_seconds()
    assert summary["observations"][0]["release_date_mjd_seconds"] == pytest.approx(
        expected_date, abs=1e-6, rel=0
    )
    assert summary["observations"][0]["start_mjd_seconds"] is None
    assert all(field["source_id"] == -1 for field in summary["fields"])
    assert plain_summary(path, selectdata=True, field="0")["measurement_set"]["row_count"] == 119
    with pytest.raises(tasks.TaskParameterError, match="parameter 'vis'.*only field, scan, timerange and spw"):
        tasks.msexplore(vis=path, preset="none", antenna="0")


@pytest.mark.parametrize(
    ("suffix", "stored_field"),
    [("ms", "J1617-7717"), ("ps.zarr", "J1617-7717_0")],
)
def test_msexplore_selects_field_and_scan_acquisitions(tmp_path, suffix, stored_field):
    fixtures = FIXTURES if suffix == "ms" else TRIAL
    path = trial_store(tmp_path, f"mssel_test_small.{suffix}", fixtures=fixtures)
    assert plain_summary(path)["measurement_set"]["row_count"] == 1058

    # Pinned CASA 6.7.6.14 msselect on this MSv2 independently selects 322
    # rows for this exact field/scan pair and none for the disjoint pair.
    selected = plain_summary(path, selectdata=True, field="J1617-7717", scan="1")
    assert selected["measurement_set"]["row_count"] == 322
    assert [(field["name"], field["row_count"]) for field in selected["fields"]] == [
        (stored_field, 322)
    ]
    assert {scan["scan_number"] for scan in selected["scans"]} == {1}
    assert sum(scan["row_count"] for scan in selected["scans"]) == 322
    assert len(selected["observations"]) == 1
    assert plain_summary(path, selectdata=True, field=stored_field, scan="1~2")["scans"] == selected["scans"]

    empty = plain_summary(path, selectdata=True, field="J1617-7717", scan="3")
    assert empty["measurement_set"]["row_count"] == 0
    assert empty["observations"] == empty["fields"] == empty["scans"] == []


@pytest.mark.parametrize("suffix", ["ms", "ps.zarr"])
def test_msexplore_summarizes_explicit_utc_timerange(tmp_path, suffix):
    fixtures = FIXTURES if suffix == "ms" else TRIAL
    path = trial_store(tmp_path, f"mssel_test_small.{suffix}", fixtures=fixtures)
    # CASA 6.7.6.14 on the archived MSv2 and an independent XRADIO read of
    # its processing set yield these occupied-row counts on either side.
    bound = "2014/09/20/10:37:40.800000"
    for operator, expected in [("<", {1: 322, 3: 184}), (">", {3: 552})]:
        summary = plain_summary(path, selectdata=True, timerange=f"{operator}{bound}")
        assert summary["measurement_set"]["row_count"] == sum(expected.values())
        scans = {}
        for scan in summary["scans"]:
            number = scan["scan_number"]
            scans[number] = scans.get(number, 0) + scan["row_count"]
        assert scans == expected

    controls = dict(selectdata=True, field="J1617-7717", scan="1")
    selected = plain_summary(path, timerange=f"<{bound}", **controls)
    assert selected["measurement_set"]["row_count"] == 322
    assert {scan["scan_number"] for scan in selected["scans"]} == {1}
    assert len(selected["fields"]) == len(selected["observations"]) == 1
    empty = plain_summary(path, timerange=f">{bound}", **controls)
    assert empty["measurement_set"]["row_count"] == 0
    assert empty["observations"] == empty["fields"] == empty["scans"] == []


def uv_coverage(path, output, **options):
    controls = {
        "avgchannel": 10000,
        "avgtime": 1e9,
        "avgscan": False,
        "avgspw": False,
        "color_by": "field",
    } | options
    result = tasks.msexplore(
        vis=path, preset="uv_coverage", plot_output=output, plot_format="txt", **controls
    )
    assert result.successful, result.describe()
    header, rows = output.read_text().split("series_key\tseries_label\tx\ty\n")
    assert "# x_axis=u\n" in header and "# y_axis=v\n" in header
    entries = [line.split("\t") for line in rows.splitlines()]
    labels = {label for _, label, _, _ in entries}
    uv = [(float(u), float(v)) for _, _, u, v in entries]
    return result.value, labels, uv


@pytest.mark.parametrize(("suffix", "label"), [("ms", "J1423-7829"), ("ps.zarr", "J1423-7829_1")])
def test_msexplore_exports_whole_window_uv_coverage(tmp_path, suffix, label):
    fixtures = FIXTURES if suffix == "ms" else TRIAL
    path = trial_store(tmp_path, f"mssel_test_small.{suffix}", fixtures=fixtures)
    output = tmp_path / "uv.txt"
    result, labels, uv = uv_coverage(path, output)
    assert result == plain_summary(path)
    assert result["measurement_set"]["row_count"] == 1058
    assert labels == {label}
    # Independent CASA 6.7.6.14 plotms text, with a rounding tolerance
    # for its five to six significant digits. Both physical windows remain.
    assert len(uv) == 46
    assert uv == sorted(uv, key=lambda point: point[0])
    np.testing.assert_allclose(uv[:2], [(-3964.56, 2938.0)] * 2, rtol=0, atol=0.01)
    np.testing.assert_allclose(uv[-2:], [(4781.23, -3727.02)] * 2, rtol=0, atol=0.01)
    assert min(v for _, v in uv) == pytest.approx(-3897.2, abs=0.01)
    assert max(v for _, v in uv) == pytest.approx(3108.19, abs=0.01)
    capped = tmp_path / "capped-uv.txt"
    assert uv_coverage(path, capped, max_points=4) == (
        result, labels, [uv[index] for index in (0, 15, 30, 45)]
    )
    before = output.read_bytes()
    with pytest.raises(tasks.TaskParameterError, match="refusing to overwrite existing output"):
        uv_coverage(path, output)
    assert output.read_bytes() == before
    if suffix == "ps.zarr":
        excluded = tmp_path / "excluded.txt"
        with pytest.raises(tasks.TaskParameterError, match="parameter 'avgchannel'.*each used window"):
            uv_coverage(path, excluded, avgchannel=8)
        assert not excluded.exists()
        # General MSv4 plotting supports avgspw=True through the observation boundary.
        uv_coverage(path, excluded, avgspw=True)
        assert excluded.is_file() and excluded.stat().st_size > 0
        # The plot only needs geometry, flags and the weights marking
        # occupancy. Visibility values are not part of its read request.
        chunk = path / "mssel_test_small_0/VISIBILITY/c/0/0/0/0"
        assert chunk.is_file()
        chunk.write_bytes(b"bad")
        assert uv_coverage(path, output, overwrite=True) == (result, labels, uv)


def test_msexplore_uv_mean_uses_all_correlations_for_acquisition_flag(tmp_path):
    path = trial_store(tmp_path, "mssel_test_small.ms", fixtures=FIXTURES)
    output = tmp_path / "uv.txt"
    _, _, original = uv_coverage(path, output)
    mark = (2824.0620738265297, -1554.406573238133)
    masked_mark = (2824.0220447861784, -1554.6006261713214)

    def mark_counts(points):
        return tuple(
            sum(np.allclose(point, expected, rtol=0, atol=1e-8) for point in points)
            for expected in (mark, masked_mark)
        )

    assert mark_counts(original) == (2, 0)

    reader = table()
    assert reader.open(str(path), nomodify=False)
    assert not reader.getcell("FLAG_ROW", 345)
    first = np.array(reader.getcell("FLAG", 345), copy=True)
    assert first.shape == (4, 64)
    first[0, :] = True
    assert reader.putcell("FLAG", 345, first)
    reader.close()
    _, _, partial = uv_coverage(path, output, overwrite=True)
    assert partial == original

    assert reader.open(str(path), nomodify=False)
    assert reader.putcell("FLAG", 345, np.ones_like(first))
    assert not reader.getcell("FLAG_ROW", 345)
    reader.close()
    result, _, masked = uv_coverage(path, output, overwrite=True)
    assert result["measurement_set"]["row_count"] == 1058
    assert len(masked) == len(original)
    # Row 345 belongs to FULL_RES. CH_AVG retains the original point.
    assert mark_counts(masked) == (1, 1)


def test_msexplore_uv_refuses_oversized_native_flag_before_replacing_output(tmp_path):
    path = trial_store(tmp_path, "mssel_test_small.ms", fixtures=FIXTURES)
    output = tmp_path / "uv.txt"
    output.write_text("preserve this report")

    reader = table()
    assert reader.open(str(path), nomodify=False)
    assert not reader.getcell("FLAG_ROW", 345)
    assert reader.getcell("FLAG", 345).shape == (4, 64)
    original = reader.getvarcol("FLAG")
    flags = {f"r{row}": original[f"r{row}"] for row in range(1, reader.nrows() + 1)}
    flags["r346"] = np.pad(flags["r346"], ((0, 0), (0, 1), (0, 0)))
    # Persist the malformed full cell in a variable-shape manager.
    # The original TiledShapeStMan cube disallows resizing its defined row.
    descriptor = dict(
        reader.getcoldesc("FLAG"), ndim=2, option=0,
        dataManagerType="StandardStMan", dataManagerGroup="UVTestFlag",
    )
    descriptor.pop("shape", None)
    assert reader.removecols("FLAG")
    assert reader.addcols({"FLAG": descriptor})
    assert reader.putvarcol("FLAG", flags)
    reader.close()
    assert reader.open(str(path))
    flag_manager, = (manager for manager in reader.getdminfo().values() if "FLAG" in manager["COLUMNS"])
    assert flag_manager["TYPE"] == "StandardStMan"
    assert reader.getcell("FLAG", 345).shape == (4, 65)
    np.testing.assert_array_equal(reader.getcell("FLAG", 346), original["r347"][..., 0])
    reader.close()

    with pytest.raises(tasks.TaskExecutionError, match="stored FLAG cell does not match"):
        uv_coverage(path, output, overwrite=True)
    assert output.read_text() == "preserve this report"


def test_msexplore_uv_reads_native_whole_and_partial_bins_without_a_main_lock(tmp_path):
    path = trial_store(tmp_path, "ms_trial.ms")
    lock = path / "table.lock"
    lock.unlink(missing_ok=True)
    original_permissions = path.stat().st_mode & 0o777
    path.chmod(0o555)
    try:
        for width in (10000, 2):
            result, _, uv = uv_coverage(path, tmp_path / f"width-{width}.txt", avgchannel=width)
            assert result["measurement_set"]["row_count"] == 120
            assert uv
        assert not lock.exists()
    finally:
        path.chmod(original_permissions)


def test_msexplore_uv_ignores_wholly_padded_wide_windows(tmp_path):
    path = trial_store(tmp_path, "mssel_test_small.ps.zarr")
    output = tmp_path / "uv.txt"
    with pytest.raises(tasks.TaskParameterError, match="parameter 'avgchannel'.*each used window"):
        uv_coverage(path, output, avgchannel=2)
    assert not output.exists()

    n_wide = 0
    for weights in path.glob("*/WEIGHT"):
        layout = zarr_metadata(weights)
        if layout["shape"][2] <= 2:
            continue
        assert layout["fill_value"] == "NaN"
        shutil.rmtree(weights / "c")
        n_wide += 1
        for role in ("FLAG", "UVW"):
            chunk = next(
                item for item in (weights.parent / role / "c").rglob("*") if item.is_file()
            )
            chunk.write_bytes(b"unused role")
    assert n_wide > 0
    result, labels, uv = uv_coverage(path, output, avgchannel=2)
    assert result == plain_summary(path)
    assert result["measurement_set"]["row_count"] == 529
    assert labels == {"J1423-7829_1"}
    assert len(uv) == 23


def uv_trial_grid(dataset, times, points):
    weights = np.full((12, 10, 8, 4), np.nan, dtype="<f4")
    weights[times, 0] = 1
    weights.tofile(dataset / "WEIGHT/c/0/0/0/0")
    flags = np.zeros_like(weights, dtype=bool)
    flags.tofile(dataset / "FLAG/c/0/0/0/0")
    uvw = np.zeros((12, 10, 3), dtype="<f8")
    uvw[times, 0, :2] = points
    uvw.tofile(dataset / "UVW/c/0/0/0")
    return flags


def test_msexplore_uv_keeps_occupied_time_anchor_and_groups_by_session(tmp_path):
    path = uncompressed_trial_msv4(tmp_path)
    weights, = path.glob("*/WEIGHT")
    dataset = weights.parent
    output = tmp_path / "uv.txt"
    time = dataset / "time"
    offsets = np.array([0, 6, 11, *range(20, 110, 10)], dtype="<f8")
    write_raw_coordinate(time, zarr_metadata(time), offsets.tobytes())
    flags = uv_trial_grid(dataset, [0, 1, 2], [(100, 30), (200, 60), (300, 90)])

    # Pinned CASA 6.7.6.14 uses the time of the flagged first acquisition
    # to place the two later centres in separate ten-second bins.
    result, _, uv = uv_coverage(path, output, avgtime=10)
    assert result["measurement_set"]["row_count"] == 3
    assert uv == [(150, 45), (300, 90)]
    flags[0, 0] = True
    flags.tofile(dataset / "FLAG/c/0/0/0/0")
    result, _, uv = uv_coverage(path, output, avgtime=10, overwrite=True)
    assert result["measurement_set"]["row_count"] == 3
    assert uv == [(200, 60), (300, 90)]

    # Two physical partitions contribute to one mean until their stored
    # session identities differ. Both keep the same numeric scan.
    second = dataset.with_name(dataset.name + "_second")
    shutil.copytree(dataset, second)
    uv_trial_grid(dataset, [0], [(100, 30)])
    uv_trial_grid(second, [2], [(300, 90)])
    result, _, uv = uv_coverage(path, output, overwrite=True)
    assert result["measurement_set"]["observation_count"] == 1
    assert uv == [(200, 60)]
    metadata = zarr_metadata(second)
    metadata["attributes"]["observation_info"]["project_UID"] = "second UV coverage session"
    put_zarr_metadata(second, metadata)
    result, _, uv = uv_coverage(path, output, overwrite=True)
    assert result["measurement_set"]["observation_count"] == 2
    assert uv == [(100, 30), (300, 90)]


def test_msexplore_uv_native_row_mask_keeps_its_time_anchor(tmp_path):
    path = trial_store(tmp_path, "ms_trial.ms")
    reader = table()
    assert reader.open(str(path), nomodify=False)
    times = reader.getcol("TIME")
    first = int(np.argmin(times))
    same_scope = np.ones(reader.nrows(), dtype=bool)
    for column in ("OBSERVATION_ID", "FIELD_ID", "SCAN_NUMBER", "DATA_DESC_ID", "ANTENNA1", "ANTENNA2"):
        values = reader.getcol(column)
        same_scope &= values == values[first]
    ordered = np.argsort(times, kind="stable")
    rows = [int(row) for row in ordered if same_scope[row]][:3]
    assert len(rows) == 3
    # Leave every other acquisition occupied but masked, and start the
    # test scope at the earliest recorded centre.
    assert reader.putcol("FLAG_ROW", np.ones(reader.nrows(), dtype=bool))
    for row, offset, u in zip(rows, (0, 6, 11), (100, 200, 300), strict=True):
        assert reader.putcell("TIME", row, float(times[first]) + offset)
        assert reader.putcell("UVW", row, np.array([u, u * 0.3, 0]))
        assert reader.putcell("FLAG", row, np.zeros_like(reader.getcell("FLAG", row)))
        assert reader.putcell("FLAG_ROW", row, False)
    reader.close()

    output = tmp_path / "uv.txt"
    assert uv_coverage(path, output, avgtime=10)[2] == [(150, 45), (300, 90)]
    assert reader.open(str(path), nomodify=False)
    assert reader.putcell("FLAG_ROW", rows[0], True)
    assert not reader.getcell("FLAG", rows[0]).any()
    reader.close()
    result, _, uv = uv_coverage(path, output, avgtime=10, overwrite=True)
    assert result["measurement_set"]["row_count"] == 120
    assert uv == [(200, 60), (300, 90)]


def test_msexplore_time_comparison_skips_the_exact_boundary_chunk(tmp_path):
    path = uncompressed_trial_msv4(tmp_path, time_chunk=1)
    weights, = path.glob("*/WEIGHT")
    coordinate = weights.parent / "time"
    layout = zarr_metadata(coordinate)
    assert layout["shape"] == layout["chunk_grid"]["configuration"]["chunk_shape"] == [12]
    assert layout["attributes"]["format"] == "unix"
    assert layout["attributes"]["scale"] == "utc"
    interval = layout["attributes"]["integration_time"]["data"]
    write_raw_coordinate(coordinate, layout, np.arange(-1, 11, dtype="<f8").tobytes())
    assert plain_summary(path)["measurement_set"]["row_count"] == 120

    # The exact boundary integration is in its own payload chunk. An
    # inclusive comparison, or filtering after reading, would fail on it.
    assert zarr_metadata(weights)["chunk_grid"]["configuration"]["chunk_shape"] == [1, 10, 8, 4]
    (weights / "c/1/0/0/0").write_bytes(b"bad")
    boundary_mjd_s = 40_587 * 86_400
    for timerange, rows, first in [
        ("<1970/01/01/00:00:00", 10, -1),
        (">1970/01/01/00:00:00", 100, 1),
        # Legacy TaQL formats its bound to six fractional digits in MJD seconds.
        ("<1970/01/01/00:00:00.00000049", 10, -1),
    ]:
        report = plain_summary(path, selectdata=True, timerange=timerange)
        summary = report["measurement_set"]
        assert summary["row_count"] == rows
        assert summary["start_mjd_seconds"] == pytest.approx(
            boundary_mjd_s + first - interval / 2, abs=1e-6, rel=0
        )
    with pytest.raises(tasks.TaskExecutionError, match="decoded chunk is 3, expected 1280"):
        plain_summary(path)


def test_msexplore_refuses_other_msv4_time_selector_forms(tmp_path):
    path = uncompressed_trial_msv4(tmp_path)
    for timerange in (
        ">10:37:40",
        "2014/09/20/10:37:40",
        ">=2014/09/20/10:37:40",
        "<2014/09/20/10:37:40,>2014/09/21/10:37:40",
        ">2147483647/01/01/00:00:00",
        "<2014/09/20/10:37:.5",
        "<2014/09/20/10:37:40.",
        "<2014/9/20/10:37:40",
        "<2014/09/20/10:37:4",
    ):
        with pytest.raises(
            tasks.TaskParameterError,
            match=r"parameter 'timerange'.*one strict.*fully qualified UTC YYYY/MM/DD/hh:mm:ss",
        ):
            plain_summary(path, selectdata=True, timerange=timerange)


@pytest.mark.parametrize(("suffix", "full", "average"), [("ms", 1, 2), ("ps.zarr", 0, 1)])
def test_msexplore_uses_each_formats_reported_spectral_window_ids(tmp_path, suffix, full, average):
    fixtures = FIXTURES if suffix == "ms" else TRIAL
    path = trial_store(tmp_path, f"mssel_test_small.{suffix}", fixtures=fixtures)
    unselected = plain_summary(path)
    windows = {item["spectral_window_id"]: item for item in unselected["spectral_windows"]}
    assert set(windows) == {full, average}

    # CASA 6.7.6.14 and independent XRADIO occupancy agree by physical
    # spectral window. The compact catalogue IDs differ between formats.
    for window_id, label, channels in [(full, "FULL_RES", 64), (average, "CH_AVG", 1)]:
        report = plain_summary(path, selectdata=True, spw=str(window_id))
        assert report["measurement_set"]["row_count"] == 529
        window, = report["spectral_windows"]
        assert window == windows[window_id]
        assert label in window["name"] and window["num_channels"] == channels
        scans = {}
        for scan in report["scans"]:
            assert scan["spectral_window_ids"] == [window_id]
            number = scan["scan_number"]
            scans[number] = scans.get(number, 0) + scan["row_count"]
        assert scans == {1: 161, 3: 368}

    for selector in (f"{average},{full},{average}", f"{full}~{average}"):
        union = plain_summary(path, selectdata=True, spw=selector)
        assert union["measurement_set"]["row_count"] == 1058
        assert union["spectral_windows"] == unselected["spectral_windows"]

    selected = plain_summary(
        path,
        selectdata=True,
        spw=str(full),
        field="J1617-7717",
        scan="1",
        timerange="<2014/09/20/10:37:40.800000",
    )
    assert selected["measurement_set"]["row_count"] == 161
    assert {scan["scan_number"] for scan in selected["scans"]} == {1}
    window, = selected["spectral_windows"]
    assert window["spectral_window_id"] == full and window["num_channels"] == 64

    if suffix == "ms":
        qualified = plain_summary(path, selectdata=True, spw="1:8~15")
        assert qualified["measurement_set"]["row_count"] == 529
        assert qualified["spectral_windows"] == [windows[full]]
    else:
        with pytest.raises(tasks.TaskParameterError, match="parameter 'spw'.*channel qualifiers"):
            plain_summary(path, selectdata=True, spw="0:8~15")
        with pytest.raises(tasks.TaskParameterError, match="parameter 'spw'.*numeric id or range"):
            plain_summary(path, selectdata=True, spw="FULL_RES")
        empty = plain_summary(path, selectdata=True, spw="2")
        assert empty["measurement_set"]["row_count"] == 0
        assert empty["spectral_windows"] == empty["scans"] == []


def duplicate_trial_partition(path):
    weight, = path.glob("*/WEIGHT")
    dataset = weight.parent
    second = path / f"{dataset.name}_second"
    shutil.copytree(dataset, second)
    frequency = second / "frequency"
    layout = zarr_metadata(frequency)
    layout["attributes"]["spectral_window_name"] = "second_window"
    put_zarr_metadata(frequency, layout)
    return dataset, second


def test_msexplore_skips_weight_chunks_in_an_excluded_spectral_window(tmp_path):
    path = uncompressed_trial_msv4(tmp_path)
    original, _ = duplicate_trial_partition(path)
    original_window, second_window = plain_summary(path)["spectral_windows"]
    assert original_window["spectral_window_id"] == 0
    assert second_window["spectral_window_id"] == 1 and second_window["name"] == "second_window"
    expected = plain_summary(path, selectdata=True, spw="1")
    assert expected["measurement_set"]["row_count"] == 120
    assert expected["spectral_windows"] == [second_window]

    chunk = original / "WEIGHT/c/0/0/0/0"
    assert chunk.stat().st_size == 12 * 10 * 8 * 4 * 4
    chunk.write_bytes(b"bad")
    assert plain_summary(path, selectdata=True, spw="1") == expected
    with pytest.raises(tasks.TaskExecutionError, match="decoded chunk is 3, expected 15360"):
        plain_summary(path, selectdata=True, spw="0")


def write_field_name(dataset, name):
    group = zarr_metadata(dataset)["attributes"]["data_groups"]["base"]
    for coordinate in (dataset / "field_name", dataset / group["field_and_source"] / "field_name"):
        count, = zarr_metadata(coordinate)["shape"]
        write_labels(coordinate, [name] * count)


def test_msexplore_refuses_ambiguous_xradio_field_alias(tmp_path):
    path = uncompressed_trial_msv4(tmp_path)
    original, = plain_summary(path)["fields"]
    name = original["name"]
    _, second = duplicate_trial_partition(path)
    write_field_name(second, f"{name}_9")
    assert {field["name"] for field in plain_summary(path)["fields"]} == {name, f"{name}_9"}
    with pytest.raises(tasks.TaskParameterError, match="parameter 'field'.*both a stored MSv4 name"):
        plain_summary(path, selectdata=True, field=name)
    assert plain_summary(path, selectdata=True, field=f"{name}_9")["measurement_set"]["row_count"] == 120
    with pytest.raises(tasks.TaskParameterError, match="parameter 'field'.*one literal"):
        plain_summary(path, selectdata=True, field="*")
    with pytest.raises(tasks.TaskParameterError, match="parameter 'scan'.*numeric id or range"):
        plain_summary(path, selectdata=True, scan="wrong")
    with pytest.raises(ValueError, match="code: InactiveParameter") as error:
        plain_summary(path, selectdata=False, scan="1")
    assert type(error.value) is ValueError
    diagnostic = str(error.value)
    assert 'parameter: Some("scan")' in diagnostic
    assert "is inactive for the resolved values" in diagnostic


@pytest.mark.parametrize(
    ("names", "alias", "refusal"),
    [
        (("target_7", "target_9"), "target", "ambiguous XRADIO alias"),
        (("literal_+7", "literal_007"), "literal", "did not match any existing MSv4 fields"),
    ],
)
def test_msexplore_requires_a_unique_canonical_field_alias(tmp_path, names, alias, refusal):
    path = uncompressed_trial_msv4(tmp_path)
    for dataset, name in zip(duplicate_trial_partition(path), names, strict=True):
        write_field_name(dataset, name)
    assert {field["name"] for field in plain_summary(path)["fields"]} == set(names)
    with pytest.raises(tasks.TaskParameterError, match=f"parameter 'field'.*{refusal}"):
        plain_summary(path, selectdata=True, field=alias)
    for name in names:
        selected = plain_summary(path, selectdata=True, field=name)
        assert selected["measurement_set"]["row_count"] == 120
        assert [field["name"] for field in selected["fields"]] == [name]


def test_plain_msexplore_refuses_nonfinite_acquisition_timestamp(tmp_path):
    path = uncompressed_trial_msv4(tmp_path)
    assert plain_summary(path)["measurement_set"]["row_count"] == 120
    dataset, = path.glob("*/WEIGHT")
    weights = np.fromfile(dataset / "c/0/0/0/0", dtype="<f4").reshape(12, 10, 8, 4)
    assert np.isfinite(weights[1]).all()

    reader = table()
    assert reader.open(str(trial_store(tmp_path, "ms_trial.ms")))
    seconds = np.unique(reader.getcol("TIME")) - 40_587 * 86_400
    reader.close()
    assert seconds.shape == (12,) and np.isfinite(seconds).all()

    coordinate = dataset.parent / "time"
    layout = zarr_metadata(coordinate)
    assert layout["chunk_grid"]["configuration"]["chunk_shape"] == [12]
    seconds[1] = np.nan
    write_raw_coordinate(coordinate, layout, seconds.astype("<f8", copy=False).tobytes())
    with pytest.raises(tasks.TaskParameterError, match="parameter 'vis'.*nonfinite timestamp"):
        tasks.msexplore(vis=path, preset="none", format="json")
    # Select the 11 other integrations from the same partition by scan.
    # The excluded time still has finite stored weights and should not count.
    write_labels(dataset.parent / "scan_name", ["3" if i == 1 else "1" for i in range(12)])
    assert plain_summary(path, selectdata=True, scan="1")["measurement_set"]["row_count"] == 110
    with pytest.raises(tasks.TaskParameterError, match="parameter 'vis'.*nonfinite timestamp"):
        plain_summary(path, selectdata=True, scan="3")


def test_msexplore_skips_weight_chunks_outside_the_selected_scan(tmp_path):
    path = uncompressed_trial_msv4(tmp_path, time_chunk=1)
    assert plain_summary(path)["measurement_set"]["row_count"] == 120
    weights, = path.glob("*/WEIGHT")
    layout = zarr_metadata(weights)
    assert layout["chunk_grid"]["configuration"]["chunk_shape"] == [1, 10, 8, 4]
    assert [codec["name"] for codec in layout["codecs"]] == ["bytes"]
    write_labels(weights.parent / "scan_name", ["3" if i == 1 else "1" for i in range(12)])
    assert plain_summary(path, selectdata=True, scan="3")["measurement_set"]["row_count"] == 10
    chunk = weights / "c/1/0/0/0"
    assert chunk.stat().st_size == 1280
    chunk.write_bytes(b"bad")

    selected = plain_summary(path, selectdata=True, scan="1")
    assert selected["measurement_set"]["row_count"] == 110
    assert {scan["scan_number"] for scan in selected["scans"]} == {1}
    with pytest.raises(tasks.TaskExecutionError, match="decoded chunk is 3, expected 1280"):
        plain_summary(path, selectdata=True, scan="3")


def name_source(fields, name):
    write_labels(fields / "source_name", [name])


def copy_phase_centre_to_source(fields):
    coordinate = fields / "SOURCE_DIRECTION"
    shutil.copytree(fields / "FIELD_PHASE_CENTER_DIRECTION", coordinate)
    layout = zarr_metadata(coordinate)
    layout["attributes"]["coordinates"] = "source_name"
    put_zarr_metadata(coordinate, layout)


def test_plain_msexplore_refuses_a_referenced_name_without_source_direction(tmp_path):
    path = uncompressed_trial_msv4(tmp_path)
    weight, = path.glob("*/WEIGHT")
    dataset = weight.parent
    group = zarr_metadata(dataset)["attributes"]["data_groups"]["base"]
    fields = dataset / group["field_and_source"]
    assert not (fields / "SOURCE_DIRECTION").exists()
    name_source(fields, "NameOnly")
    with pytest.raises(tasks.TaskParameterError, match="parameter 'vis'.*SOURCE_DIRECTION"):
        tasks.msexplore(vis=path, preset="none", format="json")


def test_plain_msexplore_keeps_base_groups_and_sources(tmp_path):
    path = uncompressed_trial_msv4(tmp_path)
    weight, = path.glob("*/WEIGHT")
    dataset = weight.parent
    metadata = zarr_metadata(dataset)
    groups = metadata["attributes"]["data_groups"]
    fields = dataset / groups["base"]["field_and_source"]
    name_source(fields, "BaseSource")
    copy_phase_centre_to_source(fields)

    second = path / f"{dataset.name}_second"
    shutil.copytree(dataset, second)
    frequency = second / "frequency"
    layout = zarr_metadata(frequency)
    layout["attributes"]["spectral_window_name"] = "second_window"
    put_zarr_metadata(frequency, layout)
    expected = plain_summary(path)
    assert expected["measurement_set"]["row_count"] == 240
    assert len(expected["sources"]) == 2
    assert {source["name"] for source in expected["sources"]} == {"BaseSource"}
    source_id, = {source["source_id"] for source in expected["sources"]}
    assert {field["source_id"] for field in expected["fields"]} == {source_id}

    alternate = dataset / "field_and_source_alternate_xds"
    shutil.copytree(fields, alternate)
    name_source(alternate, "AlternateOnly")
    metadata["attributes"]["data_groups"] = {
        "alternate": dict(groups["base"], field_and_source=alternate.name),
        **groups,
    }
    put_zarr_metadata(dataset, metadata)
    assert plain_summary(path) == expected
