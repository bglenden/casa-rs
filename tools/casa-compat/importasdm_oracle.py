#!/usr/bin/env python3
# SPDX-License-Identifier: LGPL-3.0-or-later
"""Compare native eager ASDM imports to CASA 6.7.6.14 with independent readers.

Run this script with the pinned CASA Python. Supply a Python with the native
casars package and a separate pinned XRADIO interpreter. Output and mutations
stay under --work; the stock ASDM trees are read only. Set up CASA's measures
path and legacy EVLA schema transform as described in the repository test
data reference. A work directory from the design probes can be reused as the
oracle by passing --reference-directory.
"""

from __future__ import annotations

import argparse
from contextlib import contextmanager
import json
from pathlib import Path
import os
import resource
import struct
import subprocess
import sys
from time import monotonic
import xml.etree.ElementTree as ET

import numpy as np


CASA_VERSION = "6.7.6.14"
SCRIPT = Path(__file__).resolve()
MJD_UNIX_OFFSET_S = 3_506_716_800
CORRELATIONS = ("0", "I", "Q", "U", "V", "RR", "RL", "LR", "LL", "XX", "XY", "YX", "YY")
FREQUENCY_OBSERVERS = ("REST", "lsrk", "lsrd", "BARY", "gcrs", "TOPO", "GALACTO", "LGROUP", "CMB")
ARCHIVES = {
    "alma": ("uid___A002_X72bc38_X000", 43_200, 8_640, 3_765),
    "evla": ("X_osro_013.55979.93803716435", 12_000, 960, 214),
}
IMPORT_OPTIONS = {
    "scans": "1",
    "lazy": False,
    "flagbackup": False,
    "process_syspower": False,
    "convert_ephem2geo": False,
}
MAIN_KEYS = (
    "ANTENNA1", "ANTENNA2", "OBSERVATION_ID", "ARRAY_ID", "SCAN_NUMBER",
    "FIELD_ID", "DATA_DESC_ID", "FEED1", "FEED2", "PROCESSOR_ID", "STATE_ID",
)
MAIN_SCIENCE = ("TIME", "TIME_CENTROID", "INTERVAL", "EXPOSURE", "UVW", "DATA", "FLAG",
                "FLAG_ROW", "WEIGHT", "SIGMA")
CATALOGUE = {
    "ANTENNA": ("NAME", "STATION", "POSITION", "DISH_DIAMETER"),
    "FIELD": ("NAME", "SOURCE_ID", "CODE", "TIME", "PHASE_DIR", "DELAY_DIR", "REFERENCE_DIR"),
    "SPECTRAL_WINDOW": ("NAME", "NUM_CHAN", "MEAS_FREQ_REF", "BBC_NO", "CHAN_FREQ", "CHAN_WIDTH",
                        "EFFECTIVE_BW", "RESOLUTION", "REF_FREQUENCY", "TOTAL_BANDWIDTH"),
    "POLARIZATION": ("NUM_CORR", "CORR_TYPE", "CORR_PRODUCT"),
    "FEED": ("ANTENNA_ID", "FEED_ID", "SPECTRAL_WINDOW_ID", "NUM_RECEPTORS", "POLARIZATION_TYPE",
             "RECEPTOR_ANGLE", "POL_RESPONSE", "BEAM_OFFSET", "POSITION"),
    "OBSERVATION": ("PROJECT", "TELESCOPE_NAME", "TIME_RANGE", "RELEASE_DATE", "OBSERVER"),
    "STATE": ("OBS_MODE", "SIG", "REF", "CAL", "LOAD", "SUB_SCAN"),
    "PROCESSOR": ("TYPE", "SUB_TYPE", "TYPE_ID", "MODE_ID"),
    "SOURCE": ("NAME", "SOURCE_ID", "SPECTRAL_WINDOW_ID", "TIME", "DIRECTION"),
    "POINTING": ("ANTENNA_ID", "TIME", "INTERVAL", "DIRECTION", "TARGET", "TRACKING",
                 "POINTING_OFFSET", "ENCODER", "ON_SOURCE", "OVER_THE_TOP"),
    "WEATHER": ("ANTENNA_ID", "TIME", "INTERVAL", "TEMPERATURE", "PRESSURE", "REL_HUMIDITY",
                "DEW_POINT", "WIND_SPEED", "WIND_DIRECTION"),
    "CALDEVICE": ("ANTENNA_ID", "FEED_ID", "SPECTRAL_WINDOW_ID", "TIME", "INTERVAL", "NUM_CAL_LOAD",
                  "CAL_LOAD_NAMES", "NUM_RECEPTOR", "TEMPERATURE_LOAD", "NOISE_CAL"),
    "FLAG_CMD": ("TIME", "INTERVAL", "TYPE", "REASON", "APPLIED", "COMMAND"),
}


def casa():
    import casatasks

    assert casatasks.version_string() == CASA_VERSION
    return casatasks


@contextmanager
def table(path):
    from casatools import table as new_table

    tool = new_table()
    assert tool.open(str(path)), path
    try:
        yield tool
    finally:
        tool.close()


def seconds_key(seconds):
    return np.rint(np.asarray(seconds) * 1000.0).astype(np.int64)


def peak_rss_bytes():
    rss = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss
    return rss if sys.platform == "darwin" else rss * 1024


def native_import(source, destination, outformat, apply, *, process_syspower=False):
    from casars import tasks

    options = {**IMPORT_OPTIONS, "process_syspower": process_syspower}
    start = monotonic()
    if outformat == "msv2":
        assert tasks.importasdm(asdm=source, vis=destination, applyflags=apply, **options) is None
    else:
        completion = tasks.run(
            "importasdm", asdm=source, vis=destination, applyflags=apply,
            outformat=outformat, **options,
        )
        assert completion.successful and completion.value is None, completion
        for loss in ("FLAG_CMD", "SOURCE", "WEATHER", "CALDEVICE"):
            assert loss in completion.logs, (loss, completion.logs)
    assert destination.is_dir()
    print(json.dumps({
        "seconds": monotonic() - start, "peak_rss_bytes": peak_rss_bytes(),
        "archive": source.name, "format": outformat,
    }), flush=True)


def reference_import(source, destination, apply, *, process_syspower=False):
    tasks = casa()
    options = {**IMPORT_OPTIONS, "process_syspower": process_syspower}
    start = monotonic()
    assert tasks.importasdm(
        asdm=str(source), vis=str(destination), applyflags=apply, **options,
    ) is None
    assert destination.is_dir()
    print(json.dumps({
        "seconds": monotonic() - start, "peak_rss_bytes": peak_rss_bytes(),
        "archive": source.name, "format": "casa-msv2",
    }), flush=True)


def stage_archive(archive, destination, *, omit):
    destination.mkdir()
    for entry in archive.iterdir():
        if entry.name != omit:
            (destination / entry.name).symlink_to(entry, target_is_directory=entry.is_dir())


def seed_alma(archive, destination):
    windows = {
        row.findtext("spectralWindowId"): (row.findtext("name"), int(row.findtext("numChan")))
        for row in ET.parse(archive / "SpectralWindow.xml").getroot().findall("row")
    }
    # The raw annotation names the 4096-channel window. CASA resolves that
    # ID to a name and flags the selected 124-channel window with the same
    # name, so a numeric-ID matcher alone must fail this test.
    name = "ALMA_RB_06#BB_1#SW-01#FULL_RES"
    assert windows["SpectralWindow_0"] == (name, 124)
    assert windows["SpectralWindow_16"] == (name, 4096)
    stage_archive(archive, destination, omit="Flag.xml")
    document = ET.parse(archive / "Flag.xml")
    command = document.getroot().find("row")
    assert command.findtext("flagId") == "Flag_0"
    for name, value in {
        "startTime": "4891191758655999488", "endTime": "4891191759055999488",
        "reason": "DESIGN_REVIEW_SEEDED_ONLINE_FLAG", "numAntenna": "1",
        "antennaId": "1 1 Antenna_0", "spectralWindowId": "1 1 SpectralWindow_16",
        "numSpectralWindow": "1",
    }.items():
        field = command.find(name)
        if field is None:
            field = ET.SubElement(command, name)
        field.text = value
    document.write(destination / "Flag.xml", encoding="UTF-8", xml_declaration=True)


def refused_import(source, workspace, scans, reason):
    from casars import tasks

    options = {**IMPORT_OPTIONS, "scans": scans}
    for outformat in ("msv2", "msv4"):
        before = set(workspace.iterdir())
        try:
            tasks.run(
                "importasdm", workspace=workspace, asdm=source, vis=workspace / "observation",
                applyflags=True, outformat=outformat, **options,
            )
        except (tasks.TaskParameterError, tasks.TaskExecutionError) as error:
            assert reason in error.completion.message, error
        else:
            raise AssertionError(f"{outformat} published {source.name} scan {scans}")
        assert set(workspace.iterdir()) == before


def prove_system_calibration_selection(source, destination):
    options = {**IMPORT_OPTIONS, "scans": "5"}
    assert casa().importasdm(asdm=str(source), vis=str(destination), **options) is None
    with table(destination / "SYSCAL") as tool:
        assert tool.nrows() == 36
        np.testing.assert_allclose(tool.getcell("TSYS_SPECTRUM", 0).flat[0], 109.7124, atol=1e-4)


def cell_table(path, columns, optional=False):
    if optional and not path.is_dir():
        return []
    with table(path) as tab:
        keep = [name for name in columns if name in tab.colnames()]
        return [
            {name: tab.getcell(name, row) for name in keep if tab.iscelldefined(name, row)}
            for row in range(tab.nrows())
        ]


def read_blocks(path):
    """Use casacore C++ for both MSv2 outputs, including their on-disk keys."""
    with table(path / "ANTENNA") as tab:
        names = tab.getcol("NAME")
        stations = tab.getcol("STATION")
        positions = tab.getcol("POSITION").T
        diameters = tab.getcol("DISH_DIAMETER")
    labels = np.asarray([f"{name}_{station}" for name, station in zip(names, stations, strict=True)])
    fields = cell_table(path / "FIELD", CATALOGUE["FIELD"])
    windows = cell_table(path / "SPECTRAL_WINDOW", CATALOGUE["SPECTRAL_WINDOW"])
    pol = cell_table(path / "POLARIZATION", ("CORR_TYPE",))
    descriptions = cell_table(path / "DATA_DESCRIPTION", ("SPECTRAL_WINDOW_ID", "POLARIZATION_ID"))
    states = cell_table(path / "STATE", ("OBS_MODE",))
    with table(path) as tab:
        assert "AsdmStMan" not in repr(tab.getdminfo()), path
        assert {"CORRECTED_DATA", "MODEL_DATA"}.isdisjoint(tab.colnames()), path
        assert tab.getcolkeyword("TIME", "MEASINFO")["Ref"] == "UTC"
        assert tab.getcolkeyword("UVW", "MEASINFO")["Ref"] == "ITRF"
        intents = sorted({
            intent for state in np.unique(tab.getcol("STATE_ID")) if state >= 0
            for intent in states[state]["OBS_MODE"].split(",") if intent
        })
        dd_index = tab.getcol("DATA_DESC_ID")
        blocks = {}
        for dd in np.unique(dd_index):
            description = descriptions[dd]
            spectral_id = description["SPECTRAL_WINDOW_ID"]
            window = windows[spectral_id]
            correlations = tuple(CORRELATIONS[k] for k in pol[description["POLARIZATION_ID"]]["CORR_TYPE"])
            identity = (window["NAME"], correlations)
            assert identity not in blocks, identity
            subset = tab.selectrows(np.flatnonzero(dd_index == dd).tolist())
            try:
                data = {name: subset.getcol(name) for name in (*MAIN_KEYS, *MAIN_SCIENCE)}
            finally:
                subset.close()
            for name in ("DATA", "FLAG"):
                data[name] = data[name].transpose(2, 1, 0)
            for name in ("UVW", "WEIGHT", "SIGMA"):
                data[name] = data[name].T
            data["A1"] = labels[data["ANTENNA1"]]
            data["A2"] = labels[data["ANTENNA2"]]
            data["FIELD"] = np.asarray([fields[index]["NAME"] for index in data["FIELD_ID"]])
            data["FIELD_LABEL"] = np.asarray([
                f"{fields[index]['NAME']}_{index}" for index in data["FIELD_ID"]
            ])
            data["FREQUENCIES"] = window["CHAN_FREQ"]
            data["WIDTHS"] = window["CHAN_WIDTH"]
            data["FREQUENCY_FRAME"] = np.asarray(window["MEAS_FREQ_REF"])
            data["SPECTRAL_LABEL"] = np.asarray(f"{window['NAME']}_{spectral_id}")
            data["POLARIZATION"] = np.asarray(correlations)
            order = np.lexsort((data["FEED2"], data["FEED1"], data["A2"], data["A1"], data["FIELD"],
                                data["SCAN_NUMBER"], data["OBSERVATION_ID"], seconds_key(data["TIME"])))
            for name in (*MAIN_KEYS, *MAIN_SCIENCE, "A1", "A2", "FIELD", "FIELD_LABEL"):
                data[name] = data[name][order]
            rows = list(zip(*(data[key].tolist() for key in (
                "TIME", "OBSERVATION_ID", "SCAN_NUMBER", "FIELD", "A1", "A2", "FEED1", "FEED2",
            )), strict=True))
            assert len(rows) == len(set(rows)), (path, identity)
            blocks[identity] = data
    metadata = {
        "antenna_labels": labels, "antenna_names": names, "stations": stations,
        "positions": positions, "diameters": diameters,
        "field_names": np.asarray([field["NAME"] for field in fields]),
        "field_directions": np.asarray([np.ravel(field["PHASE_DIR"])[:2] for field in fields]),
        "scan_intents": np.asarray(intents, dtype=str),
    }
    if (path / "POINTING").is_dir():
        with table(path / "POINTING") as tab:
            if tab.nrows():
                assert not tab.getcol("NUM_POLY").any(), "fixture pointing is constant per row"
                metadata.update({
                    "point_time": tab.getcol("TIME") - MJD_UNIX_OFFSET_S,
                    "point_antenna": tab.getcol("ANTENNA_ID"),
                    "point_direction": tab.getcol("DIRECTION")[:, 0, :].T,
                    "point_frame": np.asarray(tab.getcolkeyword("DIRECTION", "MEASINFO")["Ref"]),
                })
    return blocks, metadata


def compare_column(name, expected, actual, description):
    if np.asarray(expected).dtype.kind in "fc":
        if name in ("TIME", "TIME_CENTROID", "TIME_RANGE", "RELEASE_DATE"):
            limits = {"atol": 2e-6, "rtol": 0}
        elif name in ("CHAN_FREQ", "CHAN_WIDTH", "EFFECTIVE_BW", "RESOLUTION",
                      "REF_FREQUENCY", "TOTAL_BANDWIDTH"):
            limits = {"atol": 0.01, "rtol": 0}
        elif name in ("POSITION", "PHASE_DIR", "DELAY_DIR", "REFERENCE_DIR", "DIRECTION", "TARGET"):
            limits = {"atol": 1e-9 if name != "POSITION" else 1e-5, "rtol": 0}
        else:
            limits = {"atol": 1e-5, "rtol": 1e-6}
        np.testing.assert_allclose(actual, expected, **limits, err_msg=f"{description} {name}")
    else:
        np.testing.assert_array_equal(actual, expected, err_msg=f"{description} {name}")


def compare_msv2(reference, actual, expected_blocks):
    actual_blocks, _ = read_blocks(actual)
    assert actual_blocks.keys() == expected_blocks.keys(), (reference, actual)
    # Match the rows by physical window/polarization, time, field and baseline.
    # State and processor are still checked independently as exact associations.
    for identity, expected in expected_blocks.items():
        for column in ("A1", "A2", "FIELD", *MAIN_KEYS[2:], *MAIN_SCIENCE):
            compare_column(column, expected[column], actual_blocks[identity][column], identity)
    for name, columns in CATALOGUE.items():
        expected = cell_table(reference / name, columns, optional=True)
        observed = cell_table(actual / name, columns, optional=True)
        assert len(expected) == len(observed), (name, len(expected), len(observed))
        for index, (left, right) in enumerate(zip(expected, observed, strict=True)):
            assert left.keys() == right.keys(), (name, index, left.keys(), right.keys())
            for column in left:
                compare_column(column, left[column], right[column], f"{name} row {index}")


def flag_difference(original, applied):
    newly_set = changed_rows = row_flags = 0
    assert original.keys() == applied.keys()
    for identity, source in original.items():
        updated = applied[identity]
        for key in ("A1", "A2", "TIME", "FIELD", "SCAN_NUMBER", "DATA"):
            np.testing.assert_array_equal(source[key], updated[key])
        assert not np.any(source["FLAG"] & ~updated["FLAG"])
        new_flags = updated["FLAG"] & ~source["FLAG"]
        newly_set += np.count_nonzero(new_flags)
        changed_rows += np.count_nonzero(new_flags.any(axis=(1, 2)))
        row_flags += np.count_nonzero(updated["FLAG_ROW"] & ~source["FLAG_ROW"])
    return newly_set, changed_rows, row_flags


def check_seeded_alma(original, seeded):
    total = 0
    for identity, baseline in original.items():
        edited = seeded[identity]
        select = (
            ("ALMA_RB_06#BB_1#SW-01#FULL_RES" == identity[0])
            & (seconds_key(baseline["TIME"]) == 4_891_191_758_856)
            & (np.char.startswith(baseline["A1"], "CM02_") | np.char.startswith(baseline["A2"], "CM02_"))
        )
        expected = baseline["FLAG"].copy()
        expected[select] = True
        np.testing.assert_array_equal(edited["FLAG"], expected)
        # CASA leaves the independent row flag clear for this explicit SPW
        # selection even though the command flags every element in its cell.
        np.testing.assert_array_equal(edited["FLAG_ROW"], baseline["FLAG_ROW"])
        total += np.count_nonzero(select)
    assert total == 9, total


def evla_power_selection(archive):
    """Compute which original EVLA rows overlap scan 1 in raw integer ns.

    The 6.7.6.14 oracle writes the whole binary chunk. Selecting from its MS
    floating-point seconds would round away a sub-microsecond overlap at
    the edge. Read only times from the raw attachment and compare actual
    power values through casacore C++ in both outputs.
    """
    scans = ET.parse(archive / "Scan.xml").getroot()
    scan, = [row for row in scans.findall("row") if row.findtext("scanNumber").strip() == "1"]
    first, last = (int(scan.findtext(key)) for key in ("startTime", "endTime"))
    selected = []
    with (archive / "SysPower.bin").open("rb") as stream:
        for line in stream:
            if b"<content.bin>" in line:
                break
        else:
            raise AssertionError("EVLA SYSPOWER has no MIME binary part")
        assert stream.readline().strip() == b""

        def integer():
            return struct.unpack(">i", stream.read(4))[0]

        def skip_text():
            size = integer()
            assert 0 <= size <= 65536, size
            stream.seek(size, 1)

        # The data header starts with the table and container entity IDs.
        for _ in range(10):
            skip_text()
        integer()  # The old archive may leave the binary row count unspecified.
        for _ in range(5904):
            skip_text()  # antenna ID
            skip_text()  # spectral window ID
            integer()    # feed ID
            midpoint, duration = struct.unpack(">qq", stream.read(16))
            integer()    # receptor count
            selected.append(midpoint + duration // 2 > first and midpoint - duration // 2 < last)
            for _ in range(3):
                present = stream.read(1)
                assert present in (b"\x00", b"\x01"), present
                if present == b"\x01":
                    stream.seek(integer() * 4, 1)
    mask = np.asarray(selected, dtype=bool)
    assert np.count_nonzero(mask) == 432
    return mask


def compare_evla_power(archive, reference, actual):
    mask = evla_power_selection(archive)
    columns = {"ANTENNA_ID", "FEED_ID", "SPECTRAL_WINDOW_ID", "TIME", "INTERVAL",
               "SWITCHED_DIFF", "SWITCHED_SUM", "REQUANTIZER_GAIN"}
    with table(reference / "SYSPOWER") as expected, table(actual / "SYSPOWER") as native:
        assert expected.nrows() == len(mask) and native.nrows() == np.count_nonzero(mask)
        assert set(expected.colnames()) == set(native.colnames()) == columns
        for name in sorted(columns):
            compare_column(name, expected.getcol(name)[..., mask], native.getcol(name), "EVLA SYSPOWER")
    print("EVLA SYSPOWER preserved all eight columns for 432 independently selected rows", flush=True)


def save_xradio_reference(path, blocks, metadata):
    arrays = {
        f"{index}/{key}": array
        for index, block in enumerate(blocks.values())
        for key, array in block.items()
    }
    np.savez(path, count=len(blocks), **metadata, **arrays)


def check_xradio(reference, path):
    from xradio.measurement_set import open_processing_set
    from xradio.schema.check import check_datatree

    with np.load(reference) as reference_arrays:
        blocks = [
            {name.split("/", 1)[1]: reference_arrays[name] for name in reference_arrays if name.startswith(f"{i}/")}
            for i in range(int(reference_arrays["count"]))
        ]
        tree = open_processing_set(str(path), array_backend="xarray")
        assert tree.children
        issues = check_datatree(tree)
        assert not issues, str(issues)
        seen = [np.zeros(len(block["TIME"]), dtype=bool) for block in blocks]
        antenna_ids = {label: index for index, label in enumerate(reference_arrays["antenna_labels"])}
        antenna_ids.update({name: index for index, name in enumerate(reference_arrays["antenna_names"])})
        for node in tree.children.values():
            compare_xradio_dataset(node, blocks, seen, reference_arrays, antenna_ids)
        assert all(s.all() for s in seen)
        print(f"XRADIO read {sum(map(len, seen))} CASA acquisitions from {path.name}", flush=True)


def check_directions(actual, expected, label):
    direction = np.asarray(actual) - expected
    # CASA can retain negative longitude; XRADIO can emit [0, 2π).
    direction[..., 0] = (direction[..., 0] + np.pi) % (2 * np.pi) - np.pi
    np.testing.assert_allclose(direction, 0, atol=1e-9, rtol=0, err_msg=label)


def check_xradio_pointing(node, metadata, antenna_ids, in_use):
    if "point_time" not in metadata:
        assert "pointing_xds" not in node.children
        return
    expected = {}
    for t, timestamp, antenna, direction in zip(
        seconds_key(metadata["point_time"]), metadata["point_time"], metadata["point_antenna"],
        metadata["point_direction"], strict=True,
    ):
        if antenna in in_use:
            expected.setdefault((t, antenna), (timestamp, direction))
    bounds = seconds_key(node.dataset.time.values[[0, -1]])
    interior = {key for key in expected if bounds[0] <= key[0] <= bounds[1]}
    if "pointing_xds" not in node.children:
        assert not interior, "missing ALMA pointing in the selected interval"
        return
    pointing = node["pointing_xds"].dataset
    assert pointing.time_pointing.attrs["scale"].lower() == "utc"
    beam = pointing.POINTING_BEAM.transpose("time_pointing", "antenna_name", "local_sky_dir_label")
    assert beam.attrs["frame"] == {"AZELGEO": "altaz", "J2000": "fk5", "ICRS": "icrs"}[
        str(metadata["point_frame"])
    ]
    antennas = [antenna_ids[name] for name in pointing.antenna_name.values]
    actual = beam.values
    written_times = pointing.time_pointing.values
    written_keys = seconds_key(written_times)
    finite = np.isfinite(actual).all(axis=2)
    assert finite.any() and np.isnan(actual[~finite]).all()
    rows, cols = np.nonzero(finite)
    keys = [(written_keys[row], antennas[col]) for row, col in zip(rows, cols, strict=True)]
    assert len(set(keys)) == len(keys) and interior <= set(keys)
    reference = [expected[key] for key in keys]
    compare_column("TIME", [time for time, _ in reference], written_times[rows], "pointing epoch")
    check_directions(actual[rows, cols], np.asarray([value for _, value in reference]), "POINTING_BEAM")


def compare_xradio_dataset(node, blocks, seen, metadata, antenna_ids):
    dataset = node.dataset.load()
    label = dataset.frequency.attrs["spectral_window_name"]
    matches = [
        (i, block) for i, block in enumerate(blocks)
        if label == block["SPECTRAL_LABEL"] or (
            np.array_equal(dataset.polarization.values, block["POLARIZATION"])
            and dataset.frequency.shape == block["FREQUENCIES"].shape
            and np.allclose(dataset.frequency.values, block["FREQUENCIES"], atol=0.01, rtol=0)
        )
    ]
    assert len(matches) == 1, (label, [i for i, _ in matches])
    i, block = matches[0]
    baseline_index = {}
    def ids_for(labels):
        return [antenna_ids[label] for label in labels]

    for b, pair in enumerate(zip(
        ids_for(dataset.baseline_antenna1_name.values), ids_for(dataset.baseline_antenna2_name.values),
        strict=True,
    )):
        assert pair not in baseline_index, pair
        baseline_index[pair] = b
    time_index = dict(zip(seconds_key(dataset.time.values), range(dataset.sizes["time"]), strict=True))
    times = block["TIME"] - MJD_UNIX_OFFSET_S
    rows, time_positions, baseline_positions = [], [], []
    for r, (time, first, second) in enumerate(zip(
        seconds_key(times), ids_for(block["A1"]), ids_for(block["A2"]), strict=True,
    )):
        if time in time_index and (first, second) in baseline_index:
            rows.append(r)
            time_positions.append(time_index[time])
            baseline_positions.append(baseline_index[first, second])
    assert rows and not seen[i][rows].any(), label
    seen[i][rows] = True
    t, b = (np.asarray(p) for p in (time_positions, baseline_positions))
    expected_grid = np.zeros((dataset.sizes["time"], dataset.sizes["baseline_id"]), dtype=bool)
    expected_grid[t, b] = True
    assert np.count_nonzero(expected_grid) == len(rows)
    weights = dataset.WEIGHT.transpose("time", "baseline_id", "frequency", "polarization").values
    flags = dataset.FLAG.transpose("time", "baseline_id", "frequency", "polarization").values
    visibility = dataset.VISIBILITY.transpose("time", "baseline_id", "frequency", "polarization").values
    np.testing.assert_array_equal(np.isfinite(weights).any(axis=(2, 3)), expected_grid)
    assert flags[~expected_grid].all() and np.isnan(visibility[~expected_grid]).all()
    compare_column("DATA", block["DATA"][rows], visibility[t, b], label)
    compare_column("FLAG", block["FLAG"][rows] | block["FLAG_ROW"][rows, None, None], flags[t, b], label)
    compare_column("WEIGHT", np.broadcast_to(block["WEIGHT"][rows, None, :], visibility[t, b].shape),
                   weights[t, b], label)
    compare_column("UVW", block["UVW"][rows], dataset.UVW.values[t, b], label)
    compare_column("TIME", times[rows], dataset.time.values[t], label)
    compare_column("TIME_CENTROID", block["TIME_CENTROID"][rows] - MJD_UNIX_OFFSET_S,
                   dataset.TIME_CENTROID.values[t, b], label)
    compare_column("EXPOSURE", block["EXPOSURE"][rows], dataset.EFFECTIVE_INTEGRATION_TIME.values[t, b], label)
    compare_column("INTERVAL", block["INTERVAL"][rows], dataset.time.attrs["integration_time"]["data"], label)
    compare_column("SCAN_NUMBER", block["SCAN_NUMBER"][rows], dataset.scan_name.values[t].astype(int), label)
    # The archive controls above select just scan 1.
    assert sorted(dataset.scan_name.attrs["scan_intents"]) == metadata["scan_intents"].tolist(), label
    compare_column("POLARIZATION", block["POLARIZATION"], dataset.polarization.values, label)
    compare_column("CHAN_FREQ", block["FREQUENCIES"], dataset.frequency.values, label)
    compare_column("CHAN_WIDTH", block["WIDTHS"], dataset.frequency.attrs["channel_width"]["data"], label)
    assert dataset.frequency.attrs["observer"] == FREQUENCY_OBSERVERS[int(block["FREQUENCY_FRAME"])]
    assert dataset.UVW.attrs["frame"] == "fk5"
    assert dataset.time.attrs["scale"].lower() == "utc"
    ant = node["antenna_xds"].dataset
    ant_indices = ids_for(ant.antenna_name.values)
    compare_column("POSITION", metadata["positions"][ant_indices], ant.ANTENNA_POSITION.values, label)
    compare_column("DISH_DIAMETER", metadata["diameters"][ant_indices], ant.ANTENNA_DISH_DIAMETER.values, label)
    compare_column("STATION", metadata["stations"][ant_indices], ant.station_name.values, label)
    sky = node["field_and_source_base_xds"].dataset
    fields = {f"{name}_{idx}": idx for idx, name in enumerate(metadata["field_names"])}
    fields.update({name: idx for idx, name in enumerate(metadata["field_names"])})
    idx = [fields[field] for field in sky.field_name.values]
    check_directions(sky.FIELD_PHASE_CENTER_DIRECTION.values, metadata["field_directions"][idx],
                     f"{label} PHASE_DIR")
    compare_column("FIELD", [idx.index(fields[n]) for n in block["FIELD_LABEL"][rows]],
                   [idx.index(fields[n]) for n in dataset.field_name.values[t]], label)
    check_xradio_pointing(node, metadata, antenna_ids, set(ant_indices))


def child(python, *args, xradio=False):
    env = os.environ.copy()
    if xradio:
        env.pop("PYTHONPATH", None)
    subprocess.run([str(python), str(SCRIPT), *map(str, args)], env=env, check=True)


def run(args):
    args.work = args.work.resolve()
    args.datapath = args.datapath.resolve()
    args.native_python = args.native_python.absolute()
    args.xradio_python = args.xradio_python.absolute()
    if args.reference_directory is not None:
        args.reference_directory = args.reference_directory.resolve()
    fixtures = args.fixture or tuple(ARCHIVES)
    casa()
    args.work.mkdir()
    os.chdir(args.work)
    case_inputs = {}
    for key, (relative, counts, autos, commands) in ARCHIVES.items():
        if key not in fixtures:
            continue
        archive = args.datapath / relative
        assert archive.is_dir(), archive
        case_inputs[f"{key}-commands"] = (archive, False, (counts, autos, commands))
        case_inputs[f"{key}-applied"] = (archive, True, (counts, autos, commands))
    if "alma" in fixtures:
        seeded = args.work / "seeded.alma"
        seed_alma(case_inputs["alma-applied"][0], seeded)
        case_inputs["alma-seeded"] = (seeded, True, case_inputs["alma-applied"][2])
    references = {}
    for label, (archive, apply, (counts, autos, commands)) in case_inputs.items():
        expected = (args.reference_directory or args.work) / f"{label}.ms"
        if args.reference_directory is None:
            child(sys.executable, "--reference", archive, expected, int(apply))
        blocks, metadata = read_blocks(expected)
        assert sum(len(b["TIME"]) for b in blocks.values()) == counts
        assert sum(np.count_nonzero(b["A1"] == b["A2"]) for b in blocks.values()) == autos
        assert all(set(b["SCAN_NUMBER"]) == {1} for b in blocks.values())
        flag_commands = cell_table(expected / "FLAG_CMD", ("APPLIED",))
        assert len(flag_commands) == commands and {row["APPLIED"] for row in flag_commands} == {apply}
        actual = args.work / f"{label}-native.ms"
        child(args.native_python, "--import", archive, actual, "msv2", int(apply))
        compare_msv2(expected, actual, blocks)
        references[label] = blocks
        if apply:
            actual_v4 = args.work / f"{label}-native.ps.zarr"
            child(args.native_python, "--import", archive, actual_v4, "msv4", 1)
            xradio_reference = args.work / f"{label}-reference.npz"
            save_xradio_reference(xradio_reference, blocks, metadata)
            child(args.xradio_python, "--read-xradio", xradio_reference, actual_v4, xradio=True)
    if "evla" in fixtures:
        assert flag_difference(references["evla-commands"], references["evla-applied"]) == (
            2_852_672, 11_563, 6_948,
        )
        archive = case_inputs["evla-applied"][0]
        reference_power = (args.reference_directory or args.work) / "evla-syspower.ms"
        if not reference_power.is_dir():
            # Keep an optional reference directory read only.
            reference_power = args.work / "evla-syspower.ms"
            child(sys.executable, "--reference-syspower", archive, reference_power)
        actual_power = args.work / "evla-syspower-native.ms"
        child(args.native_python, "--import-syspower", archive, actual_power)
        compare_evla_power(archive, reference_power, actual_power)
    if "alma" in fixtures:
        assert flag_difference(references["alma-commands"], references["alma-applied"]) == (0, 0, 0)
        check_seeded_alma(references["alma-applied"], references["alma-seeded"])
        # Reopen eager products after making the staged input unavailable.
        hidden_seed = seeded.rename(args.work / "hidden-seed")
        actual_seed = args.work / "alma-seeded-native.ms"
        expected_seed = (args.reference_directory or args.work) / "alma-seeded.ms"
        compare_msv2(expected_seed, actual_seed, references["alma-seeded"])
        child(args.xradio_python, "--read-xradio", args.work / "alma-seeded-reference.npz",
              args.work / "alma-seeded-native.ps.zarr", xradio=True)
        negative = args.work / "refusals"
        negative.mkdir()
        missing = args.work / "missing-flag.alma"
        stage_archive(hidden_seed, missing, omit="Flag.xml")
        child(args.native_python, "--expect-refusal", missing, negative, "1",
              "Flag.xml contains 0 rows, ASDM.xml declares 3765")

        stock = case_inputs["alma-applied"][0]
        prove_system_calibration_selection(stock, args.work / "alma-scan5-casa.ms")
        child(args.native_python, "--expect-refusal", stock, negative, "5",
              "selected scans include SysCal rows")
        print("Both native formats refused incomplete flags and selected SYSCAL before publication")
    print(f"CASA/MSv2 and XRADIO/MSv4 readback passed {', '.join(fixtures)}")


def main():
    if len(sys.argv) >= 2:
        action = sys.argv[1]
        if action == "--reference":
            reference_import(Path(sys.argv[2]), Path(sys.argv[3]), bool(int(sys.argv[4])))
            return
        if action == "--reference-syspower":
            reference_import(Path(sys.argv[2]), Path(sys.argv[3]), True, process_syspower=True)
            return
        if action == "--import":
            native_import(Path(sys.argv[2]), Path(sys.argv[3]), sys.argv[4], bool(int(sys.argv[5])))
            return
        if action == "--import-syspower":
            native_import(Path(sys.argv[2]), Path(sys.argv[3]), "msv2", True, process_syspower=True)
            return
        if action == "--read-xradio":
            check_xradio(Path(sys.argv[2]), Path(sys.argv[3]))
            return
        if action == "--expect-refusal":
            refused_import(Path(sys.argv[2]), Path(sys.argv[3]), sys.argv[4], sys.argv[5])
            return
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--datapath", required=True, type=Path, help="CASA test data's unittest/importasdm")
    parser.add_argument("--work", required=True, type=Path, help="new scratch directory for products")
    parser.add_argument("--native-python", required=True, type=Path)
    parser.add_argument("--xradio-python", required=True, type=Path)
    parser.add_argument("--fixture", choices=ARCHIVES, action="append", help="limit to selected archive layouts")
    parser.add_argument("--reference-directory", type=Path, help="reuse CASA MSv2 oracle outputs")
    run(parser.parse_args())


if __name__ == "__main__":
    main()
