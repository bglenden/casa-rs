"""Validate legacy row selection against the pinned CASA MSSelector."""

from concurrent.futures import ThreadPoolExecutor
from contextlib import closing
import os
from pathlib import Path
from shutil import copytree
import subprocess
import sys
import time

import numpy as np
import pytest

from casars import tasks, tools
from test_msexplore_formats import trial_store
from test_tools_ms import pinned_casa
from test_tools_ms_selection_indices import same_record, two_spws_dataset
from test_tools_msmetadata import measures, native_dataset


@pytest.mark.parametrize("task", (tasks.split, tasks.mstransform))
def test_copied_measurement_set_opens_in_casa_after_relocation(tmp_path, monkeypatch, task):
    casa = pinned_casa()
    original = trial_store(tmp_path, "ms_trial.ms")
    output = tmp_path / "selected.ms"
    elsewhere = tmp_path / "outside"
    elsewhere.mkdir()
    monkeypatch.chdir(elsewhere)

    with closing(casa.ms()) as ms:
        assert ms.open(str(original))
        reference = ms.getdata(["data", "flag"])
    with closing(casa.table()) as table:
        assert table.open(str(original / "ANTENNA"))
        names = table.getcol("NAME")

    task(vis=original, outputvis=output, datacolumn="data", spw="0:1~4")
    relocated = elsewhere / "moved.ms"
    with closing(casa.ms()) as ms:
        assert ms.open(str(output))
        assert ms.nrow() == reference["data"].shape[-1]
    output.rename(relocated)
    with closing(casa.ms()) as ms:
        assert ms.open(str(relocated))
        selected = ms.getdata(["data", "flag"])
    np.testing.assert_array_equal(selected["data"], reference["data"][:, 1:5, :])
    np.testing.assert_array_equal(selected["flag"], reference["flag"][:, 1:5, :])
    with closing(casa.table()) as table:
        assert table.open(str(relocated))
        assert table.getkeyword("ANTENNA") == f"Table: {relocated / 'ANTENNA'}"
        assert table.close()
        assert table.open(str(relocated / "ANTENNA"))
        np.testing.assert_array_equal(table.getcol("NAME"), names)


def test_legacy_selection_rebases_without_changing_modern_selected_rows(two_spws_dataset):
    for api in (pinned_casa(), tools):
        tool = api.ms()
        assert tool.nrowold() == tool.nrowold(True) == 0
        assert tool.selectinitold() is False
        assert tool.selectold() is False
        assert tool.selecttaqlold() is False
        assert tool.open(two_spws_dataset)
        assert tool.nrowold() == tool.nrowold(True) == 60
        assert tool.selectold({}) is True
        assert tool.nrowold(True) == 30
        assert tool.nrow(True) == 60

        assert tool.selectold({"rows": np.array([41, 2, 41, 8], dtype=np.int64)})
        assert tool.nrowold(True) == 4
        assert tool.selecttaqlold(b"ROWID() == 2 && DATA_DESC_ID == 1")
        assert tool.nrowold(True) == 1
        assert tool.selecttaqlold("   ") is False
        assert tool.nrowold(True) == 1
        assert tool.selecttaqlold("DATA_DESC_ID == 9") is False
        assert tool.nrowold(True) == 0
        assert tool.selectold({"rows": [2, 8]}) is False
        assert tool.selectinitold(9) is True
        assert tool.nrowold(True) == 0
        with pytest.raises(RuntimeError, match="positive integers"):
            tool.selectinitold(-1)
        assert tool.selectinitold(-1, True)
        assert tool.nrowold(True) == 60
        assert tool.selectinitold(1)
        assert tool.nrowold(True) == 30
        assert tool.selectold({"rows": [0, 0]})
        assert tool.nrowold(True) == 2
        assert tool.selectinitold(1)
        assert tool.nrowold(True) == 30

        assert tool.selecttaql("DATA_DESC_ID == 0")
        assert tool.nrow() == 60
        assert tool.nrowold() == tool.nrowold(True) == tool.nrow(True) == 30
        assert tool.selectold({"rows": [2, 8]})
        assert tool.nrowold(True) == 2
        assert tool.nrow(True) == 30
        assert tool.reset()
        assert tool.nrowold(True) == 60
        assert tool.msselect({"spw": "1"})
        assert tool.nrowold() == tool.nrowold(True) == 30
        assert tool.selectinitold(0)
        assert tool.nrowold(True) == 0
        assert tool.selectinitold(reset=True)
        assert tool.nrowold(True) == 30
        assert tool.done()


def test_legacy_record_selects_numeric_columns_and_uvw(native_dataset):
    casa = pinned_casa()
    table = casa.table()
    assert table.open(str(native_dataset))
    time = table.getcol("TIME")
    u, v, w = table.getcol("UVW")
    antenna1, antenna2 = table.getcol("ANTENNA1"), table.getcol("ANTENNA2")
    assert table.done()
    distance = np.hypot(u, v)
    pair = antenna1[0] * 1000 + antenna2[0]
    examples = (
        ({"ANTENNA1": int(antenna1[0])}, np.ones(len(antenna1), dtype=bool)),
        ({"antenna1": int(antenna1[0])}, antenna1 == antenna1[0]),
        ({"ifr_number": [int(pair)]}, antenna1 * 1000 + antenna2 == pair),
        ({"time": [float(time[2]), float(time[-2])]}, (time >= time[2]) & (time <= time[-2])),
        ({"times": np.unique(time)[::2]}, np.isin(time, np.unique(time)[::2])),
        ({"u": [float(u.min()), float(np.median(u))]}, u <= np.median(u)),
        ({"uvdist": [0.0, float(np.median(distance))]}, distance <= np.median(distance)),
    )
    for api in (casa, tools):
        tool = api.ms()
        assert tool.open(str(native_dataset))
        for record, expected in examples:
            assert tool.selectinitold(reset=True)
            assert tool.selectold(record) is bool(expected.any()), record
            assert tool.nrowold(True) == np.count_nonzero(expected), record
        assert tool.selectinitold(reset=True)
        assert tool.selecttaqlold(f"UVW[0] <= {float(np.median(w))}")
        assert tool.nrowold(True) == np.count_nonzero(w <= np.median(w))
        assert tool.nrow(True) == len(time)
        assert tool.done()


def test_legacy_argument_forms_preserve_selection_after_errors(native_dataset):
    for api in (pinned_casa(), tools):
        tool = api.ms()
        assert tool.open(str(native_dataset))
        assert tool.selectinitold(np.int64(0))
        assert tool.selectinitold(True)
        assert tool.selectold({"rows": [3, 6, 3]})
        assert tool.nrowold(True) == 3
        for value in (1, None, np.bool_(True)):
            with pytest.raises(TypeError):
                tool.nrowold(value)
        with pytest.raises(TypeError):
            tool.selectinitold(1.5)
        with pytest.raises(TypeError):
            tool.selectold(None)
        with pytest.raises(RuntimeError, match="positive integers"):
            tool.selectinitold(None)
        with pytest.raises(RuntimeError):
            tool.selectold({"rows": [-1]})
        for predicate in ("SCAN_NUMBER ==", "\t"):
            with pytest.raises(RuntimeError):
                tool.selecttaqlold(predicate)
            assert tool.nrowold(True) == 3
        assert tool.selecttaqlold("ROWID() == 2")
        assert tool.nrowold(True) == 1
        assert tool.nrow(True) == 30
        assert tool.done()


def test_legacy_metadata_range_reads_the_saved_legacy_view(native_dataset):
    results = []
    request = ["antenna1", "scan_number", "time"]
    for api in (pinned_casa(), tools):
        tool = api.ms()
        assert tool.rangeold() == {}
        assert tool.open(str(native_dataset))
        before = tool.rangeold(request, useflags=False, blocksize=1)
        assert tool.selectold({"rows": [14, 7, 14]})
        assert tool.nrowold(True) == 3
        after = tool.rangeold(request)
        same_record(tool.range(request), before)
        assert tool.selecttaqlold("1 == 0") is False
        assert tool.rangeold(request) == {}
        assert tool.done()
        results.append((before, after))
    for expected, actual in zip(*results):
        same_record(actual, expected)



def test_legacy_taql_clauses_preserve_projection_order(native_dataset):
    order = [3, 7, 8, 3]
    for api in (pinned_casa(), tools):
        reader = api.ms()
        assert reader.open(str(native_dataset))
        for query, expected in (
            ("True LIMIT 2 OFFSET 1", [7, 8]),
            ("True ORDERBY ANTENNA2 DESC, ANTENNA1 DESC", [8, 3, 3, 7]),
            ("True LIMIT -1 OFFSET 0", [3, 7, 8]),
            ("True OFFSET -2", [8, 3]),
            ("True LIMIT 0", order),
            ("True # trailing comment", order),
        ):
            assert reader.selectold({"rows": order})
            assert reader.selecttaqlold(query)
            np.testing.assert_array_equal(reader.rangeold("rows")["rows"], expected)
        for span in ("0:1", "0:2", "2:1", "1:4", "3:1:-1"):
            assert reader.selectold({"rows": order})
            with pytest.raises(RuntimeError):
                reader.selecttaqlold(f"any(UVW[{span}] == 0)")
            np.testing.assert_array_equal(reader.rangeold("rows")["rows"], order)
        assert reader.done()


def test_legacy_identity_rebase_and_empty_usable_record_arguments(native_dataset):
    for api in (pinned_casa(), tools):
        reader = api.ms()
        assert reader.open(str(native_dataset))
        count = reader.nrow()
        for method, args in (
            (reader.selecttaql, ("",)),
            (reader.selecttaql, ("True",)),
            (reader.msselect, ({},)),
            (reader.msselect, ({"taql": "True"},)),
        ):
            assert reader.selectold({"rows": [3, 7, 8, 3]})
            assert reader.select({})
            assert reader.nrowold(True) == 4
            method(*args)
            assert reader.nrowold(True) == count
        for record in ({"ifr_number": [-4000]}, {"times": [float("nan")]}):
            assert reader.selectinitold(reset=True)
            assert reader.selectold(record) is False
            assert reader.nrowold(True) == 0
        assert reader.done()


def test_legacy_taql_giving_persists_an_ordered_reference(native_dataset, tmp_path):
    casa = pinned_casa()
    original = casa.table()
    assert original.open(str(native_dataset))
    uvw = original.getcol("UVW")
    assert original.done()
    order = [8, 3, 7, 8, 3, 6]
    for api in (casa, tools):
        reader = api.ms()
        assert reader.open(str(native_dataset))
        assert reader.selectold({"rows": [3, 7, 8, 3, 6]})
        grouping = "True GROUPBY ANTENNA1 ORDERBY ANTENNA1 DESC LIMIT 2"
        assert reader.selecttaqlold(grouping)
        grouped = reader.rangeold("rows")["rows"].copy()
        if api is casa:
            expected = grouped
            np.testing.assert_array_equal(expected, [8, 6])
        else:
            np.testing.assert_array_equal(grouped, expected, strict=True)
        assert reader.selectold({"rows": order})
        output = tmp_path / f"{api.__name__}-given.ms"
        assert reader.selecttaqlold(f'True LIMIT 3 OFFSET 1 GIVING "{output}"')
        np.testing.assert_array_equal(reader.rangeold("rows")["rows"], order[1:4])
        assert reader.done()
        for disk_api in (casa, tools):
            saved = disk_api.table()
            assert saved.open(str(output))
            np.testing.assert_array_equal(saved.getcol("UVW"), uvw[:, order[1:4]], strict=True)
            assert saved.done()

    reader = tools.ms()
    assert reader.open(str(native_dataset))
    assert reader.selectold({"rows": order})
    protected = tmp_path / "valuable"
    protected.mkdir()
    (protected / "sentinel").write_text("preserve")
    with pytest.raises(RuntimeError, match="not a true table directory"):
        reader.selecttaqlold(f'True GIVING "{protected}"')
    assert (protected / "sentinel").read_text() == "preserve"
    np.testing.assert_array_equal(reader.rangeold("rows")["rows"], order)
    assert reader.done()


def test_legacy_taql_sort_assigns_each_duplicate_its_own_row_id(native_dataset):
    reader = tools.ms()
    assert reader.open(str(native_dataset))
    order = [3, 7, 8, 3]
    assert reader.selectold({"rows": order})
    assert reader.selecttaqlold("True ORDERBY ROWID() DESC")
    np.testing.assert_array_equal(reader.rangeold("rows")["rows"], order[::-1])
    assert reader.done()


@pytest.mark.parametrize("mode", ["PLAIN", "PLAIN_BIG", "PLAIN_LITTLE", "SCRATCH"])
def test_legacy_taql_explicit_disk_output(native_dataset, tmp_path, mode):
    casa = pinned_casa()
    source_table = casa.table()
    assert source_table.open(str(native_dataset))
    selected = [7, 3, 8, 6]
    expected = source_table.getcol("UVW")[:, selected[::-1][:3]]
    expected_info = source_table.info()
    source_rows = source_table.nrows()
    assert source_table.close()
    for api in (casa, tools):
        reader = api.ms()
        assert reader.open(str(native_dataset), nomodify=False)
        assert reader.selectold({"rows": selected})
        output = tmp_path / f"{mode}-{api.__name__}.ms"
        command = f'True ORDERBY ROWID() DESC LIMIT 3 GIVING "{output}" AS {mode}'
        assert reader.selecttaqlold(command)
        assert reader.name() == str(native_dataset)
        assert reader.nrow() == source_rows and reader.nrowold(False) == source_rows
        assert reader.nrowold(True) == 3
        np.testing.assert_array_equal(reader.rangeold("rows")["rows"], [0, 1, 2])
        np.testing.assert_array_equal(reader.getdataold(["uvw"])["uvw"], expected, strict=True)
        assert reader.putdataold({"flag_row": np.ones(3, dtype=bool)}) is False
        assert reader.selecttaqlold("ROWID() == 1")
        np.testing.assert_array_equal(reader.rangeold("rows")["rows"], [1])
        assert reader.selectinitold(reset=True)
        assert reader.nrowold(True) == source_rows
        assert reader.done()
        for disk_api in (casa, tools):
            saved = disk_api.table()
            assert saved.open(str(output))
            assert saved.nrows() == 3
            assert saved.info() == expected_info
            np.testing.assert_array_equal(saved.getcol("UVW"), expected, strict=True)
            if mode in {"PLAIN_BIG", "PLAIN_LITTLE"}:
                assert saved.endianformat() == mode.split("_")[1].lower()
            assert saved.close()


@pytest.mark.parametrize("blocksize", ["2147483649", "2 + 2", "4 AS I4"])
def test_legacy_taql_output_options_record(native_dataset, tmp_path, blocksize):
    casa = pinned_casa()
    for api in (casa, tools):
        reader = api.ms()
        assert reader.open(str(native_dataset))
        target = tmp_path / f"{api.__name__}-record.ms"
        query = (f'True LIMIT 3 GIVING "{target}" AS '
                 '[type="plain", plain_little=true, endian="big", plain_little=true, '
                 f'storage="sepfile", blocksize={blocksize}, overwrite=(1 == 0)]')
        assert reader.selecttaqlold(query)
        assert reader.selectinitold(reset=True)
        with pytest.raises(RuntimeError):
            reader.selecttaqlold(query)
        assert reader.nrowold(True) == reader.nrow()
        assert reader.done()
        for disk_api in (casa, tools):
            saved = disk_api.table()
            assert saved.open(str(target))
            assert saved.endianformat() == "big" and saved.nrows() == 3
            assert saved.close()


@pytest.mark.parametrize("mode", ["multifile", "multihdf5"])
def test_legacy_taql_reference_ignores_physical_storage(native_dataset, tmp_path, mode):
    casa = pinned_casa()
    for api in (casa, tools):
        output = tmp_path / f"{api.__name__}.ms"
        with closing(api.ms()) as reader:
            assert reader.open(str(native_dataset))
            command = f'True LIMIT 3 OFFSET 2 GIVING "{output}" AS [storage="{mode}"]'
            assert reader.selecttaqlold(command)
            np.testing.assert_array_equal(reader.rangeold("rows")["rows"], [2, 3, 4])
        assert not (output / "table.mf").exists()
        with closing(casa.table()) as reader:
            assert reader.open(str(output)) and reader.nrows() == 3


@pytest.mark.parametrize("options", [
    "[]", "[plain]", '[type="plain", blocksize=2, blocksize=4 AS I4]',
])
def test_legacy_taql_rejects_incomplete_output_options(native_dataset, tmp_path, options):
    for api in (pinned_casa(), tools):
        output = tmp_path / f"{api.__name__}.ms"
        with closing(api.ms()) as reader:
            assert reader.open(str(native_dataset))
            with pytest.raises(RuntimeError):
                reader.selecttaqlold(f'True LIMIT 2 GIVING "{output}" AS {options}')
            assert not output.exists()


@pytest.mark.parametrize("mode,order", [
    ("PLAIN", "big"), ('[type="plain", endian="aipsrc"]', "big"), ("PLAIN_LOCAL", sys.byteorder),
])
def test_legacy_taql_disk_output_uses_configured_endian(native_dataset, tmp_path, mode, order):
    casa = pinned_casa()
    first, later = (tmp_path / "first.rc", tmp_path / "later.rc")
    first.write_text("table.endian*: big\n")
    later.write_text("table.endianformat: little\n")
    environment = dict(os.environ, CASARCFILES=f"{first}:{later}")
    runner = """
from importlib import import_module
import sys
factory = import_module(sys.argv[1]).ms
with __import__('contextlib').closing(factory()) as tool:
    assert tool.open(sys.argv[2])
    assert tool.selecttaqlold(f'True LIMIT 2 GIVING "{sys.argv[3]}" AS {sys.argv[4]}')
"""
    for module in ("casatools", "casars.tools"):
        output = tmp_path / f"{module}.ms"
        subprocess.run([sys.executable, "-c", runner, module, str(native_dataset), str(output), mode],
                       env=environment, check=True)
        with closing(casa.table()) as reader:
            assert reader.open(str(output))
            assert reader.endianformat() == order


def test_legacy_taql_reference_cannot_replace_a_live_measurement_set(native_dataset, tmp_path):
    for api in (pinned_casa(), tools):
        output = tmp_path / f"{api.__name__}.ms"
        copytree(native_dataset, output)
        with closing(api.ms()) as holder, closing(api.ms()) as reader:
            assert holder.open(str(output)) and reader.open(str(native_dataset))
            before = holder.nrow()
            with pytest.raises(RuntimeError):
                reader.selecttaqlold(f'True LIMIT 1 GIVING "{output}" AS [overwrite=true]')
            assert holder.nrow() == before


def test_legacy_taql_cannot_make_another_output_from_an_empty_copy(native_dataset, tmp_path):
    for api in (pinned_casa(), tools):
        first = tmp_path / f"{api.__name__}-empty.ms"
        second = tmp_path / f"{api.__name__}-next.ms"
        with closing(api.ms()) as reader:
            assert reader.open(str(native_dataset))
            assert not reader.selecttaqlold(f'False GIVING "{first}" AS PLAIN')
            assert first.exists() and reader.nrowold(True) == 0
            assert not reader.selecttaqlold(f'True GIVING "{second}" AS PLAIN')
            assert not second.exists()


def test_legacy_taql_disk_copy_uses_view_relative_ids_for_duplicate_rows(native_dataset, tmp_path):
    reader = tools.ms()
    assert reader.open(str(native_dataset))
    assert reader.selectold({"rows": [7, 3, 8, 3]})
    source = tools.table()
    assert source.open(str(native_dataset))
    expected = source.getcol("UVW")[:, [3, 8, 3]]
    assert source.close()
    target = tmp_path / "duplicate.ms"
    assert reader.selecttaqlold(f'True ORDERBY ROWID() DESC LIMIT 3 GIVING "{target}" AS PLAIN')
    np.testing.assert_array_equal(reader.getdataold(["uvw"])["uvw"], expected, strict=True)
    assert reader.done()


def test_legacy_taql_disk_copy_protects_a_concurrently_opened_output(native_dataset, tmp_path):
    root = os.environ.get("CASA_RS_TESTDATA_ROOT")
    stock = Path(root) / "measurementset" / "vla" / "ngc5921_ut.ms" if root else None
    if stock is None or not stock.is_dir():
        pytest.skip("Missing ngc5921_ut.ms")
    output = tmp_path / "existing.ms"
    copytree(native_dataset, output)
    with ThreadPoolExecutor(max_workers=1) as executor, closing(tools.ms()) as holder:
        def replace():
            with closing(tools.ms()) as reader:
                assert reader.open(str(stock))
                return reader.selecttaqlold(f'True GIVING "{output}" AS PLAIN')

        conversion = executor.submit(replace)
        deadline = time.monotonic() + 10
        while not any(tmp_path.glob(".taql-ms-*/selected.ms")):
            assert not conversion.done() and time.monotonic() < deadline
            time.sleep(0.001)
        assert holder.open(str(output))
        before = holder.nrow()
        with pytest.raises(RuntimeError, match="still open"):
            conversion.result(timeout=30)
        assert holder.nrow() == before


@pytest.mark.parametrize("copy_before_iterator", [False, True])
def test_legacy_taql_disk_copy_preserves_iterator_source(native_dataset, tmp_path,
                                                        copy_before_iterator):
    results = []
    for api in (pinned_casa(), tools):
        target = tmp_path / f"{api.__name__}.ms"
        query = f'True LIMIT 4 GIVING "{target}" AS PLAIN'
        with closing(api.ms()) as reader:
            assert reader.open(str(native_dataset))
            if copy_before_iterator:
                assert reader.selecttaqlold(query)
            assert reader.iterinitold(["SCAN_NUMBER"], maxrows=1, adddefaultsortcolumns=False)
            assert reader.iteroriginold()
            if copy_before_iterator:
                assert reader.selectinitold(reset=True)
            else:
                assert reader.selecttaqlold(query)
            assert reader.iternextold()
            positioned = reader.nrowold(True), reader.rangeold("rows")["rows"]
            if copy_before_iterator:
                assert reader.selecttaqlold("True")
                assert reader.nrowold(True) == reader.nrow()
            results.append(positioned)
    assert results[0][0] == results[1][0]
    np.testing.assert_array_equal(results[0][1], results[1][1], strict=True)


def test_legacy_taql_disk_copy_retains_the_original_polarization_source(native_dataset, tmp_path):
    for api in (pinned_casa(), tools):
        target = tmp_path / f"{api.__name__}.ms"
        with closing(api.ms()) as reader:
            assert reader.open(str(native_dataset))
            assert reader.selecttaqlold(f'True LIMIT 4 GIVING "{target}" AS PLAIN')
            assert reader.nrowold(True) == 4
            reader.selectpolarizationold([])
            assert reader.nrowold(True) == reader.nrow()


def test_legacy_taql_can_reselect_original_rows_and_keep_selected_channels(native_dataset, tmp_path):
    for api in (pinned_casa(), tools):
        output = tmp_path / f"{api.__name__}.ms"
        with closing(api.ms()) as reader:
            assert reader.open(str(native_dataset), nomodify=False)
            assert reader.selecttaqlold(f'True LIMIT 2 GIVING "{output}" AS PLAIN')
            assert reader.selectchannelold(1, 0, 1, 1)
            assert reader.selectold({"rows": [4]})
            np.testing.assert_array_equal(reader.rangeold("rows")["rows"], [4])
            assert reader.getdataold(["data"])["data"].shape[1] == 1
            flags = reader.getdataold(["flag_row"])["flag_row"]
            assert reader.putdataold({"flag_row": flags})
            assert reader.selecttaqlold(f'True LIMIT 2 GIVING "{output}" AS PLAIN')
            assert reader.selectchannelold(1, 0, 1, 1)
            assert reader.selectinitold(0)
            assert reader.getdataold(["data"])["data"].shape == (2, 1, reader.nrow())


def test_legacy_taql_can_attach_flattened_multi_ms_output(native_dataset, tmp_path):
    casa = pinned_casa()
    parts = [tmp_path / "one.ms", tmp_path / "two.ms"]
    for part in parts:
        copytree(native_dataset, part)
    source = tmp_path / "source.mms"
    with closing(tools.ms()) as creator:
        assert creator.createmultims(str(source), list(map(str, parts)), [])
    with closing(casa.table()) as original:
        assert original.open(str(source))
        expected_info = original.info()
        assert expected_info["subType"] == "CONCATENATED"
        expected_data = original.getcol("DATA", original.nrows() - 4, 4)[..., ::-1]
    for api in (casa, tools):
        output = tmp_path / f"{api.__name__}.ms"
        with closing(api.ms()) as reader:
            assert reader.open(str(source))
            assert reader.selecttaqlold(f'True ORDERBY ROWID() DESC LIMIT 4 GIVING "{output}" AS PLAIN')
            assert reader.nrowold(True) == 4
        with closing(casa.table()) as reader:
            assert reader.open(str(output))
            assert reader.info() == expected_info
            np.testing.assert_array_equal(reader.getcol("DATA"), expected_data, strict=True)
        with closing(tools.ms()) as reader:
            assert reader.open(str(output)) and reader.nrow() == 4
