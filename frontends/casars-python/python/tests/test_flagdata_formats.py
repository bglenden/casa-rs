# SPDX-License-Identifier: LGPL-3.0-or-later
"""The installed flag summary counts acquired cells in both observation formats."""

import hashlib
from ast import literal_eval
from contextlib import closing

import numpy as np
import pytest
from _ms_fixtures import FIXTURES, TRIAL, opened, read_columns, trial_store
from casars import tasks
from casars.tools import ms, table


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
        # CASA numbers the selected channels densely, including disjoint ranges.
        # Field bounds filter the whole field, leaving its unflagged bins intact.
        subset = dict(spw="0:1~2;5~6", spwchan=True, minabs=1)
        flagged = {"flagged": 1, "total": 480}
        assert tasks.flagdata(**args, **subset)["spw:channel"] == {"0:0": flagged}
        yy = tasks.flagdata(**args, **subset, correlation="YY")
        assert (yy["flagged"], yy["total"]) == (1, 480)
        assert yy["spw:channel"] == {"0:0": {"flagged": 1, "total": 120}}
        fields = tasks.flagdata(**args, **subset, fieldcnt=True)
        field = "trial" if source == native else "trial_0"
        assert fields[field]["spw:channel"] == {
            f"0:{index}": {"flagged": int(index == 0), "total": 480}
            for index in range(4)
        }
        assert not source.with_name(source.name + ".flagversions").exists()

    selected_v2 = tasks.flagdata(vis=str(native), mode="summary", antenna="0")
    selected_v4 = tasks.flagdata(vis=str(msv4), mode="summary", antenna="0")
    assert selected_v4["flagged"] == selected_v2["flagged"] == 2
    assert selected_v4["total"] == selected_v2["total"] == 1536

    assert tasks.flagmanager(vis=str(msv4), mode="list") == {"MS": str(msv4)}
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
    # CASA 6.7.6.14 selects 92 on-source or 69 off-source rows within scan 1.
    for intent, rows in (("*#ON_SOURCE", 92), ("*#OFF_SOURCE", 69)):
        subset = tasks.flagdata(**args, scan="1", spw=window, intent=intent)
        assert subset["total"] == subset["flagged"] == rows * 64 * 4
    other = tasks.flagdata(**args, scan="3", spw=window)
    assert (other["flagged"], other["total"]) == (5890, 94208)
    # XRADIO stores this descending MSv2 window in increasing frequency order.
    extra_flags = [key for key, value in other["spw:channel"].items() if value["flagged"] == 94]
    assert extra_flags == [f"{window}:{50 if suffix == 'ms' else 13}"]

    # CASA 6.7.6.14 on the same 368 rows, counting only parallel hands.
    hands = tasks.flagdata(**args, scan="3", spw=window, correlation="XX,YY")
    assert (hands["flagged"], hands["total"]) == (2946, 47104)
    assert hands["correlation"] == {
        "XX": {"flagged": 1474, "total": 23552},
        "YY": {"flagged": 1472, "total": 23552},
    }
    assert hands["spw:correlation"] == {
        f"{window}:{label}": counts for label, counts in hands["correlation"].items()
    }
    assert hands["spw:channel"][extra_flags[0]] == {"flagged": 48, "total": 736}
    grouped = tasks.flagdata(**args, scan="3", spw=window, correlation="XX", fieldcnt=True)
    field = "J1423-7829" if suffix == "ms" else "J1423-7829_1"
    assert grouped[field]["correlation"] == {"XX": hands["correlation"]["XX"]}
    assert tasks.flagdata(**args, scan="3", spw=window, correlation="ABS_XX") == other
    with pytest.raises(KeyError, match="nreport"):
        tasks.flagdata(**args, scan="3", spw=window, correlation="RR")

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


@pytest.fixture
def list_stores(tmp_path):
    source = trial_store(tmp_path, "ms_trial.ms")
    with opened(source, writable=True) as main:
        times = main.getcol("TIME")
        assert main.putcol("FLAG", np.zeros((4, 8, times.size), dtype=bool))
        assert main.putcol("FLAG_ROW", np.zeros(times.size, dtype=bool))
    store = tmp_path / "commands.ps.zarr"
    tasks.msconvert(vis=source, outputvis=store, outformat="msv4")
    return source, store, times


QUACK = "mode='quack' quackinterval=1.0 quackincrement=True"


@pytest.mark.parametrize("first", [False, True])
def test_flagdata_list_allows_only_a_leading_incremental_quack(list_stores, first):
    native, store, times = list_stores
    commands = ["mode='manual' spw='0:3'", QUACK, "mode='summary'"]
    expected = np.zeros((4, 8, times.size), dtype=bool)
    expected[:, 3, :] = True
    if first:
        commands.insert(0, QUACK)
        # Integrations are 10 seconds apart. Only the first one should be flagged.
        expected[:, :, times == times.min()] = True
    for path in (native, store):
        summary = tasks.flagdata(vis=path, mode="list", inpfile=commands, flagbackup=False)
        assert summary["name"] == f"Summary_{len(commands) - 1}"
        assert summary["flagged"] == expected.sum()
        with closing(ms()) as reader:
            assert reader.open(str(path))
            np.testing.assert_array_equal(reader.getdata(["flag"])["flag"], expected)
    rows = read_columns(native, ["FLAG_ROW"])
    np.testing.assert_array_equal(rows["FLAG_ROW"], expected.all(axis=(0, 1)))


@pytest.mark.parametrize(("action", "error"), [
    ("apply", RuntimeError), ("calculate", RuntimeError), ("none", ValueError),
])
def test_flagdata_command_overwrite_failure_keeps_input_name_and_write_order(
    list_stores, tmp_path, monkeypatch, action, error,
):
    native, store, times = list_stores
    monkeypatch.chdir(tmp_path)
    directory = tmp_path / "out"
    directory.mkdir()
    target = directory / "saved.txt"
    target.write_text("occupied")
    expected = np.zeros((4, 8, times.size), dtype=bool)
    # CASA applies flags before publishing commands. A refused save does not undo them.
    if action == "apply":
        expected[:, 3, :] = True
    for path in (native, store):
        with pytest.raises(error) as failure:
            tasks.flagdata(
                vis=path, mode="list", inpfile=["mode='manual' spw='0:3'"],
                action=action, flagbackup=False, savepars=True,
                outfile="./out/saved.txt", overwrite=False,
            )
        assert str(failure.value) == (
            "You have set overwrite to False. Remove ./out/saved.txt before saving the flag commands"
        )
        assert target.read_text() == "occupied"
        with closing(ms()) as reader:
            assert reader.open(str(path))
            np.testing.assert_array_equal(reader.getdata(["flag"])["flag"], expected)


def test_flagdata_command_file_uses_task_workspace(tmp_path, monkeypatch):
    workspace = tmp_path / "workspace"
    workspace.mkdir()
    source = trial_store(workspace, "ms_trial.ms")
    monkeypatch.chdir(tmp_path)
    decoy = tmp_path / "saved.txt"
    decoy.write_text("unrelated file")
    options = {
        "workspace": workspace, "vis": source.name, "mode": "manual", "action": "none",
        "spw": "0:3", "savepars": True, "outfile": "saved.txt", "overwrite": False,
    }
    tasks.run("flagdata", **options)
    with pytest.raises(tasks.TaskParameterError) as failure:
        tasks.run("flagdata", **options)
    assert failure.value.completion.message == (
        "You have set overwrite to False. Remove saved.txt before saving the flag commands"
    )
    assert (workspace / "saved.txt").read_text() == "spw='0:3' autocorr=False mode='manual'\n"
    assert decoy.read_text() == "unrelated file"


def test_flagdata_list_preview_with_no_runnable_agent(list_stores):
    native, store, _ = list_stores
    # Neither store has CORRECTED_DATA. CASA skips the clip agent, then
    # reports the missing nreport key instead of returning an empty summary.
    for path in (native, store):
        before = digests(path)
        with pytest.raises(KeyError) as missing:
            tasks.flagdata(
                vis=path,
                mode="list",
                inpfile=["mode='clip' datacolumn='CORRECTED'"],
                action="calculate",
                flagbackup=False,
            )
        assert missing.value.args == ("nreport",)
        assert digests(path) == before


def test_flagdata_list_thresholds_keep_original_command_index(list_stores, tmp_path, monkeypatch):
    native, store, _ = list_stores
    commands = [
        "mode='summary'",
        QUACK,
        "mode='rflag' winsize=3 timedev=[] freqdev='freq_named.txt'",
    ]
    for path in (native, store):
        work = tmp_path / path.suffix[1:]
        work.mkdir()
        monkeypatch.chdir(work)
        report = tasks.flagdata(vis=path, mode="list", inpfile=commands, action="calculate")
        assert report["name"] == "Summary_0" and report["flagged"] == 0
        # CASA 6.7.6.14 on ms_trial.ms with cleared flags. The skipped quack
        # leaves RFlag at index 2, including in the default time file name.
        for file, axis, threshold in (
            ("rflag_output_thresholds_timedev2.txt", "timedev", 0.041315926277124895),
            ("freq_named.txt", "freqdev", 0.014708785269804858),
        ):
            record = literal_eval((work / file).read_text())
            assert record["name"] == "Rflag_2"
            np.testing.assert_allclose(record[axis], [[0, 0, threshold]], rtol=1e-6)
        with closing(ms()) as reader:
            assert reader.open(str(path))
            assert not reader.getdata(["flag"])["flag"].any()


def test_flagdata_msv4_mutating_modes_list_and_calculate(tmp_path, monkeypatch):
    monkeypatch.chdir(tmp_path)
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
    for name in ("timedev", "freqdev"):
        assert f"'{name}'" in (tmp_path / f"rflag_output_thresholds_{name}0.txt").read_text()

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
