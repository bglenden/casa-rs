# SPDX-License-Identifier: LGPL-3.0-or-later
"""The installed flag summary counts acquired cells in both observation formats."""

import hashlib

import numpy as np
import pytest

from casars import tasks
from casars.tools import table

from test_msexplore_formats import FIXTURES, TRIAL, trial_store


def digests(root):
    return {
        path.relative_to(root): hashlib.sha256(path.read_bytes()).digest()
        for path in root.rglob("*")
        if path.is_file()
    }


def test_flagdata_summary_counts_stored_flags_in_both_formats(tmp_path):
    native = trial_store(tmp_path, "ms_trial.ms")
    reader = table()
    assert reader.open(str(native), nomodify=False)
    assert reader.nrows() == 120
    _, time_index = np.unique(reader.getcol("TIME"), return_inverse=True)
    scans = (time_index % 2 + 1).astype(np.int32)
    assert reader.putcol("SCAN_NUMBER", scans)
    first = np.flatnonzero(scans == 1)[0]
    second = np.flatnonzero(scans == 2)[0]
    flags = np.zeros_like(reader.getcell("FLAG", 0))
    assert flags.shape == (4, 8)
    for row in range(reader.nrows()):
        flags[:] = False
        if row == first:
            flags[0, 0] = True
        if row == second:
            flags[3, 1] = True
        assert reader.putcell("FLAG", row, flags)
        assert reader.putcell("FLAG_ROW", row, False)
    reader.close()

    msv4 = tmp_path / "summary.ps.zarr"
    converted = tasks.msconvert(vis=native, outputvis=msv4)
    assert converted.successful, converted.describe()
    before = digests(msv4)
    keys = ["antenna", "array", "correlation", "field", "flagged", "name",
            "observation", "scan", "spw", "spw:channel", "spw:correlation", "total", "type"]
    for source, array in ((native, "0"), (msv4, "-1")):
        args = dict(vis=str(source), mode="summary")
        plain = tasks.flagdata(**args)
        assert plain["flagged"] == 2 and plain["total"] == 3840
        assert "spw:channel" not in plain and "spw:correlation" not in plain
        detail = tasks.flagdata(**args, spwchan=True, spwcorr=True, name="preflight")
        assert list(detail) == keys
        assert detail["name"] == "preflight"
        assert detail["array"] == {array: {"flagged": 2, "total": 3840}}
        assert detail["spw:channel"] == {
            f"0:{channel}": {"flagged": int(channel < 2), "total": 480}
            for channel in range(8)
        }
        assert detail["spw:correlation"] == {
            f"0:{product}": {"flagged": int(product in {"XX", "YY"}), "total": 960}
            for product in ("XX", "XY", "YX", "YY")
        }
        second_scan = tasks.flagdata(**args, scan="2", spwchan=True)
        assert second_scan["scan"] == {"2": {"flagged": 1, "total": 1920}}
        assert second_scan["spw:channel"]["0:0"] == {"flagged": 0, "total": 240}
        assert second_scan["spw:channel"]["0:1"] == {"flagged": 1, "total": 240}
        assert not source.with_name(source.name + ".flagversions").exists()

    selected_v2 = tasks.flagdata(vis=str(native), mode="summary", antenna="0")
    selected_v4 = tasks.flagdata(vis=str(msv4), mode="summary", antenna="0")
    assert selected_v4["flagged"] == selected_v2["flagged"] == 2
    assert selected_v4["total"] == selected_v2["total"] == 1536

    with pytest.raises(ValueError, match="flagbackup=False"):
        tasks.flagdata(vis=str(msv4), mode="manual", action="apply", flagbackup=True)
    with pytest.raises(tasks.TaskParameterError, match="flagbackup=False") as refusal:
        tasks.run("flagdata", vis=str(msv4), mode="manual", action="apply", flagbackup=True)
    assert refusal.value.completion.parameter == "flagbackup"
    assert digests(msv4) == before

    with pytest.raises(tasks.TaskParameterError, match="MSv2") as mgr_refusal:
        tasks.run("flagmanager", vis=str(msv4), mode="list")
    assert mgr_refusal.value.completion.parameter == "vis"
    assert digests(msv4) == before


@pytest.mark.parametrize(
    ("suffix", "window", "stored_field"),
    [("ms", "1", "J1617-7717"), ("ps.zarr", "0", "J1617-7717_0")],
)
def test_flagdata_summary_intersects_field_scan_and_whole_window(
    tmp_path, suffix, window, stored_field
):
    archive = FIXTURES if suffix == "ms" else TRIAL
    source = trial_store(tmp_path, f"mssel_test_small.{suffix}", fixtures=archive)
    before = digests(source) if suffix == "ps.zarr" else None
    args = dict(vis=str(source), mode="summary", spwchan=True, spwcorr=True)
    # CASA 6.7.6.14 counts 161 rows with 256 samples per row in this window.
    counts = {"flagged": 41216, "total": 41216}
    selected = tasks.flagdata(**args, field="J1617-7717", scan="1", spw=window)
    assert {key: selected[key] for key in counts} == counts
    assert selected["field"] == {stored_field: counts}
    assert selected["scan"] == {"1": counts}
    assert selected["spw"] == {window: counts}
    for axis in ("spw:channel", "spw:correlation"):
        assert all(key.startswith(f"{window}:") for key in selected[axis])
        assert {key: sum(item[key] for item in selected[axis].values()) for key in counts} == counts
    assert tasks.flagdata(**args, field="0", scan=">0&<2", spw=window) == selected
    assert tasks.flagdata(**args, field="0", scan="1é", spw=window) == selected
    other = tasks.flagdata(**args, scan="3", spw=window)
    assert (other["flagged"], other["total"]) == (5890, 94208)
    # XRADIO stores this descending MSv2 window in increasing frequency order.
    extra_flags = [key for key, value in other["spw:channel"].items() if value["flagged"] == 94]
    assert extra_flags == [f"{window}:{50 if suffix == 'ms' else 13}"]

    with pytest.raises(RuntimeError, match="selected table has zero rows"):
        tasks.flagdata(**args, field="J1617-7717", scan="3")
    with pytest.raises(RuntimeError, match="No Spw ID"):
        tasks.flagdata(**args, spw="99")
    for invalid in (f"{int(window) + 1}~{window}", f"{window},"):
        with pytest.raises(RuntimeError, match="(?i)spw expression|invalid spw selector"):
            tasks.flagdata(**args, spw=invalid)
    assert not source.with_name(source.name + ".flagversions").exists()
    if before is not None:
        chan_subset = tasks.flagdata(vis=str(source), mode="summary", spw=f"{window}:0~3")
        assert chan_subset["total"] > 0
        with pytest.raises(tasks.TaskParameterError, match="savepars") as refusal:
            tasks.run("flagdata", vis=str(source), mode="manual", savepars=True, flagbackup=False)
        assert refusal.value.completion.parameter == "savepars"
        assert digests(source) == before


def test_flagdata_msv4_mutating_modes_list_and_calculate(tmp_path):
    native = trial_store(tmp_path, "ms_trial.ms")
    msv4 = tmp_path / "flags_target.ps.zarr"
    converted = tasks.msconvert(vis=native, outputvis=msv4)
    assert converted.successful, converted.describe()

    calc = tasks.flagdata(
        vis=str(msv4),
        mode="rflag",
        action="calculate",
        timedevscale=4.0,
        freqdevscale=4.0,
    )
    assert calc["nreport"] == 1
    assert "timedev" in calc["report0"] and "freqdev" in calc["report0"]

    tasks.flagdata(vis=str(msv4), mode="manual", spw="0:0", action="apply", flagbackup=False)
    after_manual = tasks.flagdata(vis=str(msv4), mode="summary")
    assert after_manual["flagged"] > 0

    cmd_out = tmp_path / "saved_cmds.txt"
    tasks.flagdata(
        vis=str(msv4),
        mode="list",
        inpfile=["mode='clip' clipminmax=[0.0,10.0]", "mode='extend' growtime=50.0"],
        action="apply",
        flagbackup=False,
        savepars=True,
        outfile=str(cmd_out),
    )
    assert cmd_out.is_file() and "mode='clip'" in cmd_out.read_text()

    tasks.flagdata(vis=str(msv4), mode="quack", quackinterval=1.0, action="apply", flagbackup=False)
    tasks.flagdata(vis=str(msv4), mode="elevation", lowerlimit=5.0, action="apply", flagbackup=False)
    tasks.flagdata(vis=str(msv4), mode="shadow", tolerance=0.0, action="apply", flagbackup=False)
    tasks.flagdata(vis=str(msv4), mode="tfcrop", action="apply", flagbackup=False)

    with pytest.raises(tasks.TaskParameterError) as savepars_refusal:
        tasks.run(
            "flagdata",
            vis=str(msv4),
            mode="manual",
            action="apply",
            flagbackup=False,
            savepars=True,
            outfile="",
        )
    assert savepars_refusal.value.completion.parameter == "savepars"
