# SPDX-License-Identifier: LGPL-3.0-or-later
"""Public listobs contract against CASA 6.7.6.14 and the XRADIO fixture."""

from hashlib import sha256
import inspect
import json
import os
from pathlib import Path
import re
import subprocess

import numpy as np
import pytest

from casars import tasks, tools
from test_msexplore_formats import FIXTURES, trial_store


CASA_PYTHON = Path(
    os.environ.get("CASA_RS_CASA_PYTHON", "/Applications/CASA.app/Contents/MacOS/python3")
)
SIGNATURE = (
    "(vis='', selectdata=True, spw='', field='', antenna='', uvrange='', timerange='', "
    "correlation='', scan='', intent='', feed='', array='', observation='', verbose=True, "
    "listfile='', listunfl=False, cachesize=50.0, overwrite=False)"
)
SELECTION = {"field": "J1617-7717", "scan": "1", "spw": "1"}
DISJOINT = {**SELECTION, "field": "J1423-7829"}


def task_signature():
    signature = inspect.signature(tasks.listobs)
    return str(signature.replace(
        parameters=[
            parameter.replace(annotation=inspect.Parameter.empty)
            for parameter in signature.parameters.values()
        ],
        return_annotation=inspect.Signature.empty,
    ))


def source_files(path):
    return {
        file.relative_to(path): sha256(file.read_bytes()).hexdigest()
        for file in path.rglob("*")
        if file.is_file() and file.name != "table.lock"
    }


def expose_quarter_row(vis):
    """Expose one of the four correlations of an otherwise fully flagged row."""
    reader = tools.table()
    assert reader.open(str(vis), nomodify=False)
    try:
        selected, = np.where(
            (reader.getcol("SCAN_NUMBER") == 1)
            & (reader.getcol("FIELD_ID") == 0)
            & (reader.getcol("DATA_DESC_ID") == 1)
        )
        assert len(selected) == 161
        row = int(selected[0])
        assert reader.getcell("FLAG_ROW", row)
        flags = reader.getcell("FLAG", row)
        assert flags.shape == (4, 64)
        assert flags.all()
        flags[0, :] = False
        assert reader.putcell("FLAG", row, flags)
        assert reader.putcell("FLAG_ROW", row, False)
    finally:
        reader.close()


def assert_selected_record(record, *, spw, state, field_name="J1617-7717"):
    assert set(record) == {
        "BeginTime", "EndTime", "IntegrationTime", "field_0", "nfields",
        "numrecords", "scan_1", "timeref",
    }
    assert record["numrecords"] == 161
    assert record["nfields"] == 1
    assert record["BeginTime"] == pytest.approx(56920.44165333333, abs=1e-10, rel=0)
    assert record["EndTime"] == pytest.approx(56920.44185555555, abs=1e-10, rel=0)
    assert record["IntegrationTime"] == pytest.approx(17.472000122070312, abs=1e-6)
    assert record["timeref"] == "UTC"
    field = record["field_0"]
    assert field["name"] == field_name
    direction = field["direction"]
    assert (direction["type"], direction["refer"]) == ("direction", "J2000")
    assert direction["m0"] == {"unit": "rad", "value": pytest.approx(-2.0166351279611745)}
    assert direction["m1"] == {"unit": "rad", "value": pytest.approx(-1.348938156506846)}
    subscan = record["scan_1"]["0"]
    assert subscan["FieldId"] == 0 and subscan["FieldName"] == field["name"]
    assert subscan["scanId"] == 1 and subscan["StateId"] == state
    assert subscan["nRow"] == 161
    assert subscan["IntegrationTime"] == pytest.approx(1.9199966430664062, abs=1e-4)
    assert subscan["BeginTime"] == pytest.approx(56920.44165333333, abs=1e-10, rel=0)
    assert subscan["EndTime"] == pytest.approx(56920.44185555555, abs=1e-10, rel=0)
    np.testing.assert_array_equal(subscan["SpwIds"], np.array([spw], dtype="int64"), strict=True)


def test_listobs_selected_record_text_and_overwrite(tmp_path, capsys):
    assert task_signature() == SIGNATURE
    with pytest.raises(AssertionError, match="the vis parameter must be a path that exists"):
        tasks.listobs()
    vis = trial_store(tmp_path, "mssel_test_small.ms", fixtures=FIXTURES)
    expose_quarter_row(vis)
    source = source_files(vis)
    listing = tmp_path / "selected.txt"
    result = tasks.listobs(vis, listfile=listing, listunfl=True, **SELECTION)
    assert_selected_record(result, spw=1, state=1)
    assert result["field_0"]["code"] == "none"
    verbose = listing.read_text()
    assert "ObservationID = 0" in verbose and "ArrayID = 0" in verbose
    assert "Data records: 161" in verbose
    assert re.search(r"J1617-7717\s+161\s+0\.25\s+\[1\]", verbose)
    assert "CALIBRATE_ATMOSPHERE#OFF_SOURCE" in verbose

    with pytest.raises(RuntimeError, match="already exists"):
        tasks.listobs(vis, listfile=listing, verbose=False, **SELECTION)
    assert listing.read_text() == verbose
    with pytest.raises(tasks.TaskParameterError, match="scalar CASA selection"):
        tasks.listobs(vis, scan=["1"], spw="1", listfile=listing, overwrite=True)
    assert listing.read_text() == verbose
    with pytest.raises(tasks.TaskParameterError, match="feed selection is unavailable"):
        tasks.listobs(vis, feed="999")
    assert source_files(vis) == source

    compact = tasks.listobs(
        vis, listfile=listing, overwrite=True, verbose=False, listunfl=True, **SELECTION
    )
    assert_selected_record(compact, spw=1, state=1)
    concise = listing.read_text()
    assert "ObservationID" not in concise and "ScanIntent" not in concise
    assert "nUnflRows" in concise and re.search(r"\s161\s+0\.25\s*$", concise, flags=re.M)
    no_flags = tmp_path / "no-flags.txt"
    tasks.listobs(vis, listfile=no_flags, **SELECTION)
    assert "nUnflRows" not in no_flags.read_text()
    capsys.readouterr()
    logged = tasks.listobs(vis, verbose=False, **SELECTION)
    assert_selected_record(logged, spw=1, state=1)
    lines = capsys.readouterr().err
    assert lines.count("Data records: 161") == 1
    assert "ObservationID" not in lines
    full = tasks.listobs(
        vis, selectdata=False, scan="999", spw="999", feed="999",
        listfile=tmp_path / "unselected.txt",
    )
    assert full["numrecords"] == 1058 and full["nfields"] == 2
    assert {"scan_1", "scan_3", "field_0", "field_1"} <= full.keys()
    # Scan 1 and the other field each have rows in window 1, but never together.
    assert tasks.listobs(vis, listfile=tmp_path / "disjoint.txt", **DISJOINT) == {}
    assert source_files(vis) == source


def test_listobs_matches_casa_record_and_unflagged_report(tmp_path):
    if not CASA_PYTHON.is_file():
        pytest.skip("CASA Python is unavailable")
    vis = trial_store(tmp_path, "mssel_test_small.ms", fixtures=FIXTURES)
    expose_quarter_row(vis)
    source = source_files(vis)
    probe = """
import inspect
import json
from pathlib import Path
import sys
from casatasks import listobs, version_string

assert version_string() == '6.7.6.14'
vis = sys.argv[1]
selection = json.loads(sys.argv[2])
records = {'signature': str(inspect.signature(listobs))}
for verbose in [True, False]:
    listing = f'casa-{verbose}.txt'
    records[str(verbose)] = listobs(
        vis, listfile=listing, listunfl=True, verbose=verbose, **selection
    )
for name, options in [
    ('vector', {'scan': ['1'], 'spw': '1'}),
    ('feed', {'feed': '999'}),
]:
    full = listobs(vis, listfile=f'casa-{name}.txt', **options)
    records[name] = {'rows': full['numrecords'], 'scan_3': 'scan_3' in full}
sentinel = Path('casa-sentinel.txt')
sentinel.write_text('keep the existing listing')
try:
    listobs(vis, listfile=str(sentinel), **selection)
except RuntimeError as error:
    assert 'already exists' in str(error)
    assert sentinel.read_text() == 'keep the existing listing'
else:
    raise AssertionError('CASA replaced an existing listfile without overwrite=True')
disjoint = {**selection, 'field': 'J1423-7829'}
assert listobs(vis, listfile='casa-disjoint.txt', **disjoint) == {}
Path('oracle.json').write_text(json.dumps(records, default=lambda value: value.tolist()))
"""
    proc = subprocess.run(
        [str(CASA_PYTHON), "-I", "-c", probe, str(vis), json.dumps(SELECTION)],
        cwd=tmp_path,
        env={**os.environ, "MPLCONFIGDIR": str(tmp_path / "mpl")},
        capture_output=True,
        text=True,
        timeout=120,
    )
    assert proc.returncode == 0, proc.stdout + proc.stderr
    expected = json.loads((tmp_path / "oracle.json").read_text())
    assert task_signature() == expected["signature"]
    assert expected["vector"] == expected["feed"] == {"rows": 1058, "scan_3": True}
    for verbose in [True, False]:
        listing = tmp_path / f"native-{verbose}.txt"
        record = tasks.listobs(vis, listfile=listing, listunfl=True, verbose=verbose, **SELECTION)
        normalized = json.loads(json.dumps(record, default=lambda value: value.tolist()))
        wanted = expected[str(verbose)]
        for key in ("BeginTime", "EndTime", "IntegrationTime"):
            wanted[key] = pytest.approx(wanted[key], rel=0, abs=1e-7)
            wanted["scan_1"]["0"][key] = pytest.approx(
                wanted["scan_1"]["0"][key], rel=0, abs=1e-7
            )
        for key in ("m0", "m1"):
            quantity = wanted["field_0"]["direction"][key]
            quantity["value"] = pytest.approx(quantity["value"], rel=0, abs=1e-14)
        assert normalized == wanted

        native = listing.read_text()
        casa = (tmp_path / f"casa-{verbose}.txt").read_text()
        for report in (native, casa):
            assert "Data records: 161" in report
            assert "Total elapsed time = 17.472 seconds" in report
            assert ("ObservationID" in report) == verbose
            assert "BBC Num" in report
            window = next(
                line.split() for line in report.splitlines()
                if "ALMA_RB_03#BB_1#SW-01#FULL_RES" in line
            )
            assert window == [
                "1", "ALMA_RB_03#BB_1#SW-01#FULL_RES", "64", "TOPO",
                "86290.305", "-31250.000", "2000000.0", "85305.9300", "1",
                "XX", "XY", "YX", "YY",
            ]
            assert re.search(r"\s161\s+0\.25\s*$", report, flags=re.M)
            if verbose:
                sources = report.split("Sources: 6\n", 1)[1].splitlines()
                assert [line.split()[:3] for line in sources[1:7]] == [
                    [str(source_id), name, str(spw)]
                    for source_id, name in enumerate(("J1617-7717", "J1423-7829"))
                    for spw in range(3)
                ]
    assert source_files(vis) == source


def test_listobs_selected_xradio_processing_set(tmp_path):
    vis = trial_store(tmp_path, "mssel_test_small.ps.zarr")
    source = source_files(vis)
    listing = tmp_path / "msv4.txt"
    # XRADIO renumbered this window, qualified the field name, and omitted
    # MSv2 STATE. The unqualified field selection still resolves the same field.
    result = tasks.listobs(vis, listfile=listing, **{**SELECTION, "spw": "0"})
    assert_selected_record(result, spw=0, state=-1, field_name="J1617-7717_0")
    report = listing.read_text()
    assert "Data records: 161" in report
    assert re.search(r"\bJ1617-7717_0\s+161\s+\[0\]", report)
    assert "ArrayID = -1" in report and result["field_0"]["code"] == ""
    assert "ALMA_RB_03#BB_1#SW-01#FULL_RES" in report
    assert "BBC Num" not in report
    with pytest.raises(RuntimeError, match="unflagged counts"):
        tasks.listobs(vis, listfile=listing, overwrite=True, listunfl=True)
    assert listing.read_text() == report
    assert tasks.listobs(
        vis, listfile=tmp_path / "disjoint-v4.txt", **{**DISJOINT, "spw": "0"}
    ) == {}
    assert source_files(vis) == source
