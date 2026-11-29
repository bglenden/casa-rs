# SPDX-License-Identifier: LGPL-3.0-or-later
"""Interrupt public transform tasks at their opt-in test checkpoints."""

import shutil
import signal

import numpy as np
import pytest

from casars import _core, tasks, tools
from _table_readback import open_table
from test_tools_msmetadata import measures, native_dataset
from test_tools_simulator import configure


def messages(path):
    log = open_table(path)
    try:
        return list(log.getcol("MESSAGE"))
    finally:
        assert log.done()


def checkpoints(log, stage):
    prefix = f"transform test checkpoint {stage}"
    return [message.removeprefix(prefix) for message in log if message.startswith(prefix)]


def dataset_bytes(path):
    return {file.relative_to(path): file.read_bytes() for file in path.rglob("*")
            if file.is_file() and file.name != "table.lock"}


@pytest.mark.skipif(
    not hasattr(_core, "_arm_transform_test"), reason="requires transform-test-hooks on POSIX"
)
@pytest.mark.parametrize(
    ("surface", "options", "stage"),
    [
        pytest.param("mstransform", {}, "visibility", id="mstransform"),
        pytest.param("split", {}, "visibility", id="split"),
        pytest.param(
            "mstransform", {"createmms": True, "separationaxis": "scan"},
            "visibility", id="mstransform-mms",
        ),
        pytest.param("mstransform", {}, "scalar", id="scalar"),
    ],
)
def test_sigint_discards_staged_transform_and_allows_retry(
    surface, options, stage, native_dataset, tmp_path, monkeypatch
):
    source = tmp_path / "input.ms"
    shutil.copytree(native_dataset, source)
    output = tmp_path / "output.ms"
    logfile = tmp_path / "interrupted.logtable"
    input_metadata = (source / "table.dat").read_bytes()
    reader = open_table(source)
    rows = reader.nrows()
    input_data = reader.getcol("DATA")
    input_flags = reader.getcol("FLAG")
    assert reader.done()
    assert rows > 1

    task = getattr(tasks, surface)
    parameters = {
        "vis": str(source),
        "outputvis": str(output),
        "datacolumn": "data",
        "spw": "0:1~2",
        **options,
    }
    monkeypatch.setenv("CASA_RS_LOG_STDERR_PRIORITY", "off")
    monkeypatch.setenv("CASA_RS_LOG_TABLE", str(logfile))
    monkeypatch.setenv("CASA_RS_LOG_TABLE_PRIORITY", "DEBUG")
    _core._arm_transform_test(stage)
    with pytest.raises(KeyboardInterrupt):
        task(**parameters)

    log = messages(logfile)
    assert any(message.startswith(f"{surface} interrupted") for message in log)
    if stage == "visibility":
        assert checkpoints(log, "VisibilityBatchStarted") == ["(0)"]
        assert checkpoints(log, "VisibilityBatchStaged") == ["(0)"]
    else:
        assert checkpoints(log, "ScalarChunkStaged") == [""]
        assert not checkpoints(log, "VisibilityBatchStarted")
    assert not checkpoints(log, "BeforePublication")
    assert not output.exists()
    assert not list(tmp_path.glob(".output.ms.casa-rs-incomplete-*"))
    assert (source / "table.dat").read_bytes() == input_metadata
    reader = open_table(source)
    assert reader.nrows() == rows
    np.testing.assert_array_equal(reader.getcol("DATA"), input_data)
    np.testing.assert_array_equal(reader.getcol("FLAG"), input_flags)
    assert reader.done()

    retry_log = tmp_path / "retry.logtable"
    monkeypatch.setenv("CASA_RS_LOG_TABLE", str(retry_log))
    _core._arm_transform_test("observe")
    task(**parameters)
    assert checkpoints(messages(retry_log), "VisibilityBatchStarted")[:2] == ["(0)", "(1)"]
    assert not list(tmp_path.glob(".output.ms.casa-rs-incomplete-*"))

    out = open_table(output)
    assert out.nrows() == rows
    assert out.getcol("DATA").shape == (input_data.shape[0], 2, rows)
    assert out.getcol("FLAG").shape == (input_flags.shape[0], 2, rows)
    assert out.done()
    metadata = tools.msmetadata()
    assert metadata.open(str(output))
    assert metadata.nchan(0) == 2
    assert metadata.done()


@pytest.mark.skipif(
    not hasattr(_core, "_arm_transform_test"), reason="requires transform-test-hooks on POSIX"
)
@pytest.mark.parametrize("surface", ["mstransform", "split"])
@pytest.mark.parametrize(
    "stage", ["selection-facts", "ordinary-order", "timerange-scan", "timerange-flags"]
)
def test_sigint_stops_ordinary_row_metadata(surface, stage, native_dataset, tmp_path, monkeypatch):
    source = tmp_path / "input.ms"
    shutil.copytree(native_dataset, source)
    selector = {"spw": "0:1~2"}
    if stage.startswith("timerange-"):
        table = tools.table()
        assert table.open(str(source), nomodify=False)
        try:
            assert table.nrows() > 4
            if stage == "timerange-scan":
                scans = np.full(table.nrows(), 1, dtype=np.int32)
                scans[-2:] = 3
                assert table.putcol("SCAN_NUMBER", scans)
                selector["scan"] = "3"
            else:
                flags = np.ones(table.nrows(), dtype=bool)
                flags[-2:] = False
                assert table.putcol("FLAG_ROW", flags)
                selector["spw"] = "(0:1~2)"
        finally:
            assert table.done()
        selector["timerange"] = ">00:00:00"
    before = dataset_bytes(source)
    output = tmp_path / "output.ms"
    logfile = tmp_path / "interrupted.logtable"
    monkeypatch.setenv("CASA_RS_LOG_STDERR_PRIORITY", "off")
    monkeypatch.setenv("CASA_RS_LOG_TABLE", str(logfile))
    monkeypatch.setenv("CASA_RS_LOG_TABLE_PRIORITY", "DEBUG")
    task = getattr(tasks, surface)
    request = dict(vis=str(source), outputvis=str(output), datacolumn="data", **selector)

    _core._arm_transform_test(stage)
    with pytest.raises(KeyboardInterrupt):
        task(**request)

    log = messages(logfile)
    assert any(line.startswith(f"{surface} interrupted") for line in log)
    if stage == "selection-facts":
        assert checkpoints(log, "SelectionFactsFinished") == ["(2)"]
        assert not checkpoints(log, "OrderKeysStarted")
    elif stage.startswith("timerange-"):
        first = "(2)" if stage == "timerange-scan" else "(1)"
        assert checkpoints(log, "TimeDefaultFinished") == [first]
        assert not checkpoints(log, "SelectionFactsFinished")
    else:
        assert checkpoints(log, 'OrderKeysStarted("OBSERVATION_ID", ') == ["2)"]
        assert checkpoints(log, 'OrderKeysProjected("OBSERVATION_ID", ') == ["2)"]
    assert not checkpoints(log, "ScalarChunkStaged")
    assert not checkpoints(log, "BeforePublication")
    assert not output.exists()
    assert not list(tmp_path.glob(".output.ms.casa-rs-incomplete-*"))
    assert dataset_bytes(source) == before

    reader = open_table(source)
    try:
        keys = (
            "OBSERVATION_ID", "ARRAY_ID", "SCAN_NUMBER", "STATE_ID", "FIELD_ID",
            "DATA_DESC_ID", "TIME",
        )
        order = np.lexsort([np.arange(reader.nrows()), *(reader.getcol(key) for key in reversed(keys))])
        if stage == "timerange-scan":
            order = order[reader.getcol("SCAN_NUMBER")[order] == 3]
        expected_data = reader.getcol("DATA")[:, 1:3, order]
        expected_flags = reader.getcol("FLAG")[:, 1:3, order]
    finally:
        assert reader.done()
    assert task(**request) is None
    reader = open_table(output)
    try:
        np.testing.assert_array_equal(reader.getcol("DATA"), expected_data)
        np.testing.assert_array_equal(reader.getcol("FLAG"), expected_flags)
    finally:
        assert reader.done()
    assert dataset_bytes(source) == before


@pytest.fixture
def mms_setup_source(tmp_path, measures):
    source = tmp_path / "two-window.ms"
    simulator = tools.simulator()
    assert simulator.open(str(source))
    configure(simulator)
    assert simulator.setspwindow(
        spwname="L2", freq="1.404GHz", deltafreq="1MHz", nchannels=4, stokes="XX YY"
    )
    assert simulator.observe("F", "L", starttime="0s", stoptime="30s")
    assert simulator.observe("F", "L2", starttime="0s", stoptime="30s")
    assert simulator.close()
    return source


@pytest.mark.skipif(
    not hasattr(_core, "_arm_transform_test"), reason="requires transform-test-hooks on POSIX"
)
@pytest.mark.parametrize(
    ("surface", "stage", "options"),
    [
        pytest.param(
            "mstransform", "mms-partition-scan", dict(createmms=True, separationaxis="scan"),
            id="create-scan",
        ),
        pytest.param(
            "mstransform", "mms-partition-scan", dict(createmms=True, separationaxis="auto"),
            id="create-auto",
        ),
        pytest.param(
            "mstransform", "mms-inventory", dict(combinespws=True), id="retain-inventory",
        ),
        pytest.param(
            "mstransform", "mms-scan-span",
            dict(timeaverage=True, timespan="scan", timebin="0.001s"), id="retain-transform-span",
        ),
        pytest.param(
            "split", "mms-scan-span", dict(keepmms=True, combine="scan", timebin="0.001s"),
            id="retain-split-span",
        ),
    ],
)
def test_sigint_stops_multi_ms_setup(surface, stage, options, mms_setup_source, tmp_path, monkeypatch):
    source = mms_setup_source
    if options.get("createmms"):
        options = dict(options, numsubms=2)
    else:
        members = [tmp_path / "first.ms", tmp_path / "second.ms"]
        for member in members:
            shutil.copytree(source, member)
        source = tmp_path / "input.mms"
        tool = tools.ms()
        assert tool.createmultims(str(source), list(map(str, members)), [])
        assert tool.done()

    before = dataset_bytes(source)
    output = tmp_path / "output.ms"
    control = tmp_path / "control.ms"
    logfile = tmp_path / "interrupted.logtable"
    task = getattr(tasks, surface)
    request = dict(vis=str(source), datacolumn="data", **options)
    if surface == "mstransform":
        request["disableparallel"] = True
    expected_return = task(outputvis=str(control), **request)

    monkeypatch.setenv("CASA_RS_LOG_STDERR_PRIORITY", "off")
    monkeypatch.setenv("CASA_RS_LOG_TABLE", str(logfile))
    monkeypatch.setenv("CASA_RS_LOG_TABLE_PRIORITY", "DEBUG")
    _core._arm_transform_test(stage)
    with pytest.raises(KeyboardInterrupt):
        task(outputvis=str(output), **request)

    log = messages(logfile)
    assert any(line.startswith(f"{surface} interrupted") for line in log)
    if stage == "mms-partition-scan":
        assert checkpoints(log, "MultiMsPartitionScanRead") == ["(2)"]
    elif stage == "mms-inventory":
        assert checkpoints(log, "MultiMsInventoryRead") == [""]
    else:
        assert checkpoints(log, "MultiMsSpanScansRead") == [""]
        assert checkpoints(log, "MultiMsSpanStarted") == ['("SCAN_NUMBER")']
    assert not checkpoints(log, "ScalarChunkStaged")
    assert not checkpoints(log, "BeforePublication")
    assert not output.exists()
    assert not list(tmp_path.glob(".output.ms.casa-rs-incomplete-*"))
    assert dataset_bytes(source) == before

    assert task(outputvis=str(output), **request) is expected_return
    expected = sorted((control / "SUBMSS").glob("*.ms"))
    actual = sorted((output / "SUBMSS").glob("*.ms"))
    assert len(expected) == len(actual) == 2
    for reference_path, actual_path in zip(expected, actual):
        reference, reader = open_table(reference_path), open_table(actual_path)
        try:
            assert reader.nrows() == reference.nrows() > 0
            for column in ("DATA", "FLAG", "FLAG_ROW", "SCAN_NUMBER", "DATA_DESC_ID", "TIME"):
                np.testing.assert_array_equal(reader.getcol(column), reference.getcol(column))
        finally:
            assert reference.done()
            assert reader.done()
    assert dataset_bytes(source) == before


@pytest.fixture
def averaging_source(native_dataset, tmp_path):
    path = tmp_path / "averaging.ms"
    shutil.copytree(native_dataset, path)
    table = tools.table()
    assert table.open(str(path), nomodify=False)
    try:
        times, integrations = np.unique(table.getcol("TIME"), return_inverse=True)
        assert len(times) >= 3
        shape = table.getcol("DATA").shape
        assert shape[:2] == (2, 4)
        samples = (integrations + 1) * 10 + np.arange(4)[None, :, None] + np.arange(2)[:, None, None]
        data = (samples + 1j * samples).astype(np.complex64)
        flags = np.zeros(shape, dtype=bool)
        flags[0, 1, integrations == 0] = True
        assert table.putcol("DATA", data)
        assert table.putcol("FLAG", flags)
        assert table.putcol("FLAG_ROW", np.zeros(shape[-1], dtype=bool))
        for column in ("WEIGHT", "SIGMA"):
            assert table.putcol(column, np.ones((shape[0], shape[-1]), dtype=np.float32))
        baselines = tuple(zip(table.getcol("ANTENNA1"), table.getcol("ANTENNA2"), strict=True))
    finally:
        assert table.done()
    expected = {}
    for pair in set(baselines):
        rows = np.array([value == pair for value in baselines])
        assert rows.sum() >= 3
        selected = data[:, 1:3, rows]
        valid = ~flags[:, 1:3, rows]
        expected[pair] = np.where(valid, selected, 0).sum(axis=2) / valid.sum(axis=2)
    return path, expected


@pytest.mark.skipif(
    not hasattr(_core, "_arm_transform_test"), reason="requires transform-test-hooks on POSIX"
)
def test_untimed_flag_filter_keeps_original_read_plan(averaging_source, tmp_path, monkeypatch):
    source, _ = averaging_source
    output = tmp_path / "unaveraged.ms"
    logfile = tmp_path / "untimed.logtable"
    table = open_table(source)
    try:
        rows = table.nrows()
        assert rows > 2
    finally:
        assert table.done()
    monkeypatch.setenv("CASA_RS_LOG_STDERR_PRIORITY", "off")
    monkeypatch.setenv("CASA_RS_LOG_TABLE", str(logfile))
    monkeypatch.setenv("CASA_RS_LOG_TABLE_PRIORITY", "DEBUG")
    _core._arm_transform_test("observe")
    tasks.mstransform(vis=str(source), outputvis=str(output), datacolumn="data", keepflags=False)
    assert checkpoints(messages(logfile), "FlagReadStarted") == [f"({rows})"]


@pytest.mark.skipif(
    not hasattr(_core, "_arm_transform_test"), reason="requires transform-test-hooks on POSIX"
)
def test_timed_split_signal_handler_cannot_write_its_source(averaging_source, tmp_path):
    source, expected = averaging_source
    output = tmp_path / "average.ms"
    ms = tools.ms()
    assert ms.open(str(source), nomodify=False)
    calls = []
    try:
        replacement = np.full_like(ms.getdata(["data"])["data"], 1000 + 1000j)

        def write_source(_signum, _frame):
            assert ms.name() == str(source)
            try:
                calls.append(ms.putdata({"data": replacement}))
            except RuntimeError as error:
                calls.append(str(error))

        previous = signal.signal(signal.SIGINT, write_source)
        try:
            _core._arm_transform_test("time-input")
            assert ms.split(str(output), spw="0:1~2", timebin="100s")
        finally:
            signal.signal(signal.SIGINT, previous)
        assert calls == ["ms tool is busy with a timed split"]
        assert ms.putdata({"data": replacement})
    finally:
        assert ms.done()

    table = open_table(output)
    try:
        pairs = tuple(zip(table.getcol("ANTENNA1"), table.getcol("ANTENNA2"), strict=True))
        assert len(pairs) == len(expected) and set(pairs) == expected.keys()
        np.testing.assert_allclose(table.getcol("DATA"),
                                   np.stack([expected[pair] for pair in pairs], axis=-1))
    finally:
        assert table.done()


@pytest.mark.skipif(
    not hasattr(_core, "_arm_transform_test"), reason="requires transform-test-hooks on POSIX"
)
def test_timed_split_omits_test_handshake_with_retained_read_locks(averaging_source, tmp_path):
    source, _ = averaging_source
    ms = tools.ms()
    assert ms.open(str(source), lock=True)
    delivered = []
    previous = signal.signal(signal.SIGINT, lambda signum, _frame: delivered.append(signum))
    try:
        _core._arm_transform_test("time-input")
        assert ms.split(str(tmp_path / "locked.ms"), timebin="100s")
    finally:
        signal.signal(signal.SIGINT, previous)
        assert ms.done()
    assert delivered == []


@pytest.mark.skipif(
    not hasattr(_core, "_arm_transform_test"), reason="requires transform-test-hooks on POSIX"
)
def test_timed_split_cancellation_preserves_replaceable_destination(averaging_source, tmp_path):
    source, expected = averaging_source
    output = tmp_path / "average.ms"
    output.mkdir()
    inode = output.stat().st_ino
    ms = tools.ms()
    assert ms.open(str(source))
    try:
        _core._arm_transform_test("before-tool-publication")
        with pytest.raises(KeyboardInterrupt):
            ms.split(str(output), timebin="100s")
        assert output.stat().st_ino == inode
        assert not list(output.iterdir())
        assert ms.split(str(output), timebin="100s")
    finally:
        assert ms.done()
    table = open_table(output)
    try:
        assert table.nrows() == len(expected)
    finally:
        assert table.done()


@pytest.mark.skipif(
    not hasattr(_core, "_arm_transform_test"), reason="requires transform-test-hooks on POSIX"
)
@pytest.mark.parametrize("surface", ["mstransform", "split", "ms.split"])
@pytest.mark.parametrize(
    ("mode", "started", "finished"),
    [
        ("time-flags", "FlagReadStarted", "FlagReadFinished"),
        ("time-metadata", "TimeMetadataStarted", "TimeMetadataFinished"),
        ("time-output-metadata", "OutputMetadataStarted", "OutputMetadataFinished"),
        ("time-input", "TimeInputStarted", "TimeInputAccumulated"),
        ("before-publication", None, None),
    ],
)
def test_sigint_stops_time_average_and_preserves_output(
    surface, mode, started, finished, averaging_source, native_dataset, tmp_path, monkeypatch, request,
):
    source, expected = averaging_source
    output = tmp_path / "average.ms"
    logfile = tmp_path / "time-interrupted.logtable"
    source_bytes = dataset_bytes(source)
    legacy = surface == "ms.split"
    if legacy:
        ms = tools.ms()
        assert ms.open(str(source))
        request.addfinalizer(ms.done)

        def run():
            assert ms.split(str(output), spw="0:1~2", timebin="100s")
    else:
        task = getattr(tasks, surface)
        parameters = dict(vis=str(source), outputvis=str(output), datacolumn="data",
                          spw="0:1~2", timebin="100s", keepflags=False)
        if surface == "mstransform":
            parameters.update(timeaverage=True)

        def run():
            assert task(**parameters) is None

    monkeypatch.setenv("CASA_RS_LOG_STDERR_PRIORITY", "off")
    monkeypatch.setenv("CASA_RS_LOG_TABLE", str(logfile))
    monkeypatch.setenv("CASA_RS_LOG_TABLE_PRIORITY", "DEBUG")
    if mode == "before-publication":
        # An output already present at dispatch is refused. Simulate another
        # producer publishing while this invocation still holds private staging.
        other = tmp_path / "other.ms"
        shutil.copytree(native_dataset, other)
        old_bytes = dataset_bytes(other)

        def publish_other(signum, frame):
            if legacy:
                assert ms.name() == str(source)
            other.rename(output)
            signal.default_int_handler(signum, frame)

        previous = signal.signal(signal.SIGINT, publish_other)
    _core._arm_transform_test(
        "before-tool-publication" if legacy and mode == "before-publication" else mode
    )
    try:
        with pytest.raises(KeyboardInterrupt):
            run()
    finally:
        if mode == "before-publication":
            signal.signal(signal.SIGINT, previous)

    log = messages(logfile)
    assert any(message.startswith(f"{surface} interrupted") for message in log)
    assert dataset_bytes(source) == source_bytes
    assert not list(tmp_path.glob(".average.ms.casa-rs-incomplete-*"))
    assert not list(tmp_path.glob(".tmp*"))
    if mode == "before-publication":
        assert checkpoints(log, "BeforeToolPublication" if legacy else "BeforePublication") == [""]
        assert dataset_bytes(output) == old_bytes
        if not legacy:
            output.rename(other)
    else:
        first_block = '("FIELD_ID", 2)' if mode == "time-output-metadata" else "(2)"
        assert checkpoints(log, started) == [first_block]
        assert checkpoints(log, finished) == [first_block]
        if mode == "time-input":
            assert checkpoints(log, "TimeInputRead") == ["(2)"]
        assert not checkpoints(log, "BeforePublication")
        assert not checkpoints(log, "BeforeToolPublication")
        assert not checkpoints(log, "VisibilityBatchStaged")
        assert not output.exists()

    retry_log = tmp_path / "time-retry.logtable"
    monkeypatch.setenv("CASA_RS_LOG_TABLE", str(retry_log))
    if legacy and mode == "before-publication":
        # The real replacement path holds the destination's table locks.
        run()
    else:
        _core._arm_transform_test("observe")
        run()
        retry = messages(retry_log)
        assert checkpoints(retry, "TimeInputAccumulated")[:2] == ["(2)", "(1)"]
    assert not list(tmp_path.glob(".average.ms.casa-rs-incomplete-*"))
    table = open_table(output)
    try:
        pairs = tuple(zip(table.getcol("ANTENNA1"), table.getcol("ANTENNA2"), strict=True))
        assert len(pairs) == len(expected) and set(pairs) == expected.keys()
        np.testing.assert_allclose(table.getcol("DATA"),
                                   np.stack([expected[pair] for pair in pairs], axis=-1))
        np.testing.assert_array_equal(table.getcol("FLAG"), False)
        np.testing.assert_array_equal(table.getcol("FLAG_ROW"), False)
    finally:
        assert table.done()
