# SPDX-License-Identifier: LGPL-3.0-or-later
"""Independent persisted-output checks for the CASA 6.7.6.14 concat fixtures."""

import os
import shutil
from contextlib import ExitStack
from itertools import pairwise
from pathlib import Path

import numpy as np
import pytest


def _open(stack, tools, path):
    table = tools.table()
    stack.callback(table.done)
    table.open(str(path))
    return table


def _rows(tools, path):
    with ExitStack() as stack:
        return _open(stack, tools, path).nrows()


def _compare_main(stack, readers, outputs, count):
    tables = [_open(stack, reader, ms) for ms in outputs for reader in readers]
    assert all(t.nrows() == count for t in tables)
    for column in (
        "TIME",
        "ANTENNA1",
        "ANTENNA2",
        "DATA_DESC_ID",
        "FIELD_ID",
        "PROCESSOR_ID",
        "FLAG_ROW",
    ):
        expected = tables[0].getcol(column)
        for table in tables[1:]:
            np.testing.assert_array_equal(
                table.getcol(column), expected, err_msg=column
            )
    desc = tables[0].getcol("DATA_DESC_ID")
    # getcol requires one cell shape. Bound each read by both row count and DD.
    edges = np.r_[0, np.flatnonzero(desc[1:] != desc[:-1]) + 1, len(desc)].tolist()
    samples = 0
    for start, stop in pairwise(edges):
        for row in range(start, stop, 4096):
            size = min(4096, stop - row)
            for column in ("DATA", "FLAG", "UVW", "WEIGHT", "SIGMA"):
                expected = tables[0].getcol(column, row, size)
                if column == "DATA":
                    samples += expected.size
                for table in tables[1:]:
                    actual = table.getcol(column, row, size)
                    np.testing.assert_array_equal(actual, expected, err_msg=column)
    return samples


def _compare_neptune(stack, readers, outputs, inputs):
    path = "FIELD/EPHEM1_Neptune_57494.36900000.tab"
    tables = [_open(stack, reader, ms / path) for ms in outputs for reader in readers]
    assert all(t.nrows() == 535 for t in tables)
    for col in ("MJD", "RA", "DEC", "Rho", "RadVel", "diskLong", "diskLat"):
        expected = tables[0].getcol(col)
        for table in tables[1:]:
            np.testing.assert_array_equal(table.getcol(col), expected, err_msg=col)
    native = outputs[1]
    main = _open(stack, readers[0], native)
    provenance = main.getkeyword("CASA_RS_ASDM_PROVENANCE")
    assert provenance["VERSION"] == 2
    assert provenance["MODE"] == "merged"
    assert provenance["ROW_MAP_TABLE"] == "CASA_RS_ASDM_PROVENANCE_ROWS"
    input_entries = provenance["INPUTS"]
    assert {entry["MS"] for entry in input_entries.values()} == {
        p.name for p in inputs
    }
    expected_rows = {}
    for entry in input_entries.values():
        source = next(ms for ms in inputs if ms.name == entry["MS"])
        assert set(entry["TABLES"]) == {p.name for p in source.glob("ASDM_*")}
        for original, merged in entry["TABLES"].items():
            assert merged == original
            expected_rows[(entry["MS"], original)] = _rows(
                readers[0], source / original
            )
    for reader in readers:
        prov_rows = _open(stack, reader, native / "CASA_RS_ASDM_PROVENANCE_ROWS")
        if prov_rows.nrows() > 0:
            ms_col = prov_rows.getcol("SOURCE_MS").tolist()
            table_col = prov_rows.getcol("TABLE_NAME").tolist()
            counts = {}
            for ms_name, table_name in zip(ms_col, table_col):
                key = (ms_name, table_name)
                counts[key] = counts.get(key, 0) + 1
            for key, count in expected_rows.items():
                assert counts.get(key, 0) == count
        for table_name in {t for _, t in expected_rows}:
            assert _rows(reader, native / table_name) >= 0
    assert not list(native.glob("CASA_RS_INPUT_*"))


@pytest.mark.parametrize(
    "names, options, rows, samples",
    [
        (
            ["nep2-shrunk.ms", "nep1-shrunk.ms", "nep3-shrunk.ms"],
            {"copypointing": False, "forcesingleephemfield": ["Neptune"]},
            18_810,
            338_580,
        ),
        (["X1127a.smaller.ms", "Xd21.smaller.ms"], {}, 197_503, 6_557_100),
    ],
    ids=["neptune", "processor"],
)
def test_published_concat_tables(tmp_path, monkeypatch, names, options, rows, samples):
    root = os.environ.get("CASA_RS_TESTDATA_ROOT")
    if not root:
        pytest.skip("requires CASA 6.7.6.14 concat data")
    casa = pytest.importorskip("casatasks")
    ct = pytest.importorskip("casatools")
    from casars import tasks, tools

    data = Path(root).resolve() / "unittest/concat"
    monkeypatch.chdir(tmp_path)
    inputs = [shutil.copytree(data / name, Path(name)) for name in names]
    history = [_rows(ct, ms / "HISTORY") for ms in inputs]
    native = Path("native.ms")
    reference = Path("reference.ms")
    tasks.concat(vis=names, concatvis=str(native), **options)
    assert [_rows(ct, ms / "HISTORY") for ms in inputs] == history
    # CASA may modify donor HISTORY. Give it disposable copies.
    copies = [str(shutil.copytree(ms, Path("oracle") / ms)) for ms in inputs]
    casa.concat(vis=copies, concatvis=str(reference), **options)
    readers = (ct, tools)
    outputs = (reference, native)
    with ExitStack() as stack:
        assert _compare_main(stack, readers, outputs, rows) == samples
        if options.get("forcesingleephemfield"):
            _compare_neptune(stack, readers, outputs, inputs)
    for name in ("POINTING", "FLAG_CMD", "CALDEVICE", "SYSPOWER"):
        expected = sum(_rows(ct, ms / name) for ms in inputs if (ms / name).is_dir())
        if name == "POINTING" and not options.get("copypointing", True):
            expected = 0
        for reader in readers:
            assert _rows(reader, native / name) == expected
