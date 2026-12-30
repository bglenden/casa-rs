# SPDX-License-Identifier: LGPL-3.0-or-later
"""Installed, CLI-free metadata reads from the pinned MS trial pair."""

import json
import shutil

import numpy as np
import pytest

from casars import tasks, tools
from _ms_fixtures import FIXTURES, TRIAL, trial_store, uncompressed_trial_msv4, write_labels


STATIONS = ["W08", "W16", "W24", "W32", "W40"]
MSV4_ANTENNAS = [f"{station}_{station}" for station in STATIONS]
PROJECT = "casa-rs-ms-trial"


def update_attributes(group, **replacements):
    header = group / "zarr.json"
    metadata = json.loads(header.read_text())
    metadata["attributes"].update(replacements)
    header.write_text(json.dumps(metadata))


def stored_entries(directory):
    return {
        path.relative_to(directory): (path.stat().st_mode, path.read_bytes())
        for path in directory.rglob("*") if path.is_file()
    }


def test_msmetadata_catalogue_reads_both_formats_without_visibility(tmp_path):
    native = trial_store(tmp_path, "ms_trial.ms")
    store = trial_store(tmp_path, "ms_trial.ps.zarr")
    # Leave the XRADIO array metadata intact but render any chunk decode invalid.
    for role in ("VISIBILITY", "WEIGHT", "FLAG"):
        chunks = [path for path in (store / "ms_trial_0" / role / "c").rglob("*") if path.is_file()]
        assert chunks
        for chunk in chunks:
            chunk.write_bytes(b"invalid payload")
    persisted = stored_entries(store)

    metadata = tools.msmetadata()
    with pytest.raises(RuntimeError, match="not attached"):
        metadata.name()

    assert metadata.open(str(native))
    assert metadata.name() == str(native)
    assert metadata.nantennas() == 5
    assert metadata.nfields() == metadata.nobservations() == 1
    assert metadata.fieldnames() == ["trial"]
    assert metadata.antennanames() == metadata.antennastations() == STATIONS
    assert metadata.antennastations([2, 0, 2]) == ["W24", "W08", "W24"]
    assert metadata.observatorynames() == ["VLA"]
    assert metadata.observers() == ["casa-rs"]
    assert metadata.projects() == [PROJECT]
    assert metadata.nspw() == 1
    assert metadata.nchan(0) == metadata.chanfreqs(0).size == metadata.chanwidths(0).size == 8
    assert metadata.nscans() == 1
    np.testing.assert_array_equal(metadata.scannumbers(), [1])
    assert metadata.nrows() == 120

    invalid = tmp_path / "invalid.ps.zarr"
    invalid.mkdir()
    (invalid / "zarr.json").write_text("not JSON")
    with pytest.raises(RuntimeError):
        metadata.open(str(invalid))
    assert metadata.name() == str(native)
    assert metadata.nrows() == 120

    assert metadata.open(str(store), maxcache=0)
    assert metadata.name() == str(store)
    assert metadata.nantennas() == 5
    assert metadata.nfields() == metadata.nobservations() == 1
    assert metadata.fieldnames() == ["trial_0"]
    assert metadata.antennanames() == MSV4_ANTENNAS
    assert metadata.antennastations() == metadata.antennastations([-1]) == STATIONS
    assert metadata.antennanames([2, 0, 2]) == ["W24_W24", "W08_W08", "W24_W24"]
    assert metadata.antennastations([2, 0, 2]) == ["W24", "W08", "W24"]
    assert metadata.observatorynames() == ["VLA"]
    assert metadata.observers() == ["casa-rs"]
    assert metadata.projects() == [PROJECT]
    assert metadata.nspw() == 1
    assert metadata.nchan(0) == metadata.chanfreqs(0).size == metadata.chanwidths(0).size == 8

    with pytest.raises(RuntimeError, match="Antenna ID 5 out of range"):
        metadata.antennanames(5)
    for operation in (
        lambda: metadata.antennastations(obsid=0),
        lambda: metadata.antennastations("W08_W08"),
        metadata.nstates,
    ):
        with pytest.raises(NotImplementedError, match=r"MSv4.*#1055"):
            operation()

    with pytest.raises(RuntimeError):
        metadata.open(str(invalid))
    assert metadata.name() == str(store)
    assert metadata.fieldnames() == ["trial_0"]
    assert metadata.close() and metadata.done()
    with pytest.raises(RuntimeError, match="not attached"):
        metadata.projects()
    assert stored_entries(store) == persisted


def test_msmetadata_msv4_antennaids_use_stored_names_and_last_matching_station(tmp_path):
    store = uncompressed_trial_msv4(tmp_path)
    second = store / "ms_trial_1"
    shutil.copytree(store / "ms_trial_0", second)
    write_labels(second / "antenna_xds/station_name", [*STATIONS[:-1], "W41"])

    metadata = tools.msmetadata()
    assert metadata.open(str(store))
    # The two W40_W40 entries share a name but occupy distinct stations.
    assert metadata.antennastations([4, 5]) == ["W40", "W41"]
    np.testing.assert_array_equal(metadata.antennaids("W40_W40"), [5])
    np.testing.assert_array_equal(metadata.antennaids(["W40_W40", "W*"]), [5, 0, 1, 2, 3])
    np.testing.assert_array_equal(metadata.antennaids("W40_W40", mindiameter="26m"), [])
    with pytest.raises(RuntimeError, match="Unknown antenna W40"):
        metadata.antennaids("W40")
    assert metadata.done()


@pytest.mark.parametrize("suffix", ["ms", "ps.zarr"])
def test_msmetadata_spectral_axes_follow_the_stored_window_order(tmp_path, suffix):
    native = suffix == "ms"
    source = trial_store(
        tmp_path, f"mssel_test_small.{suffix}", fixtures=FIXTURES if native else TRIAL,
    )
    before = stored_entries(source) if not native else None
    metadata = tools.msmetadata()
    assert metadata.open(str(source))
    assert metadata.nspw() == (3 if native else 2)
    assert metadata.nspw(includewvr=False) == 2
    np.testing.assert_array_equal(metadata.wvrspws(), [0] if native else [])
    np.testing.assert_array_equal(metadata.wvrspws(complement=True), [1, 2] if native else [0, 1])

    full, average = (1, 2) if native else (0, 1)
    base_name = "ALMA_RB_03#BB_1#SW-01#"
    full_name, average_name = base_name + "FULL_RES", base_name + "CH_AVG"
    assert metadata.namesforspws([average, full, average]) == (
        [average_name, full_name, average_name] if native
        else [average_name + "_2", full_name + "_1", average_name + "_2"]
    )
    # Independently read from CASA's native window and XRADIO's frequency coordinate.
    centres_hz = 84321554999.9 + np.arange(64) * 31250000.0
    expected = centres_hz[::-1] if native else centres_hz
    assert metadata.nchan(full) == 64
    np.testing.assert_allclose(metadata.chanfreqs(full), expected, atol=1e-4, rtol=0)
    np.testing.assert_array_equal(metadata.chanwidths(full, "MHz"), np.full(64, -31.25 if native else 31.25))
    np.testing.assert_allclose(metadata.chanfreqs(full, "mm"), 299792458.0 / expected / 1e-3, atol=0, rtol=1e-13)
    width_hz = -31250000.0 if native else 31250000.0
    np.testing.assert_array_equal(metadata.chanwidths(full, "m"), np.full(64, 299792458.0 / width_hz))
    with pytest.raises(RuntimeError, match="From/to units not consistent"):
        metadata.chanwidths(full, "km/s")
    assert metadata.meanfreq(full, "GHz") == pytest.approx(expected.mean() / 1e9, rel=1e-12)
    assert metadata.reffreq(full) == {
        "m0": {"unit": "Hz", "value": 86305929999.9}, "refer": "TOPO", "type": "frequency",
    }

    assert metadata.nchan(average) == 1
    np.testing.assert_array_equal(metadata.chanfreqs(average), [85290304999.9])
    np.testing.assert_array_equal(metadata.chanwidths(average), [1812500000.0])
    assert metadata.reffreq(average)["m0"]["value"] == 86196554999.9
    with pytest.raises(RuntimeError, match="Spectral window ID .* out of range"):
        metadata.nchan(metadata.nspw())
    assert metadata.done()
    if before is not None:
        assert stored_entries(source) == before


@pytest.mark.parametrize("suffix", ["ms", "ps.zarr"])
def test_msmetadata_reports_stored_scan_and_intent_membership(tmp_path, suffix):
    native = suffix == "ms"
    source = trial_store(tmp_path, f"mssel_test_small.{suffix}", fixtures=FIXTURES if native else TRIAL)
    before = stored_entries(source) if not native else None
    expected = {
        1: ["CALIBRATE_ATMOSPHERE#OFF_SOURCE", "CALIBRATE_ATMOSPHERE#ON_SOURCE",
            "CALIBRATE_WVR#OFF_SOURCE", "CALIBRATE_WVR#ON_SOURCE"],
        3: ["CALIBRATE_DELAY#ON_SOURCE", "CALIBRATE_PHASE#ON_SOURCE"],
    }
    metadata = tools.msmetadata()
    assert metadata.open(str(source))
    assert metadata.nscans() == 2
    np.testing.assert_array_equal(metadata.scannumbers(), [1, 3])
    np.testing.assert_array_equal(metadata.scannumbers(obsid=0), [1, 3])
    assert metadata.intents() == sorted(expected[1] + expected[3])
    # Pinned CASA 6.7.6.14, at the last centre of scan 1 and in the gap to scan 3.
    np.testing.assert_array_equal(metadata.scansfortimes(4917926175.36), [1])
    assert metadata.scansfortimes(4917926200.0).size == 0
    np.testing.assert_array_equal(metadata.scansfortimes(4917926200.0, tol=60.0), [1, 3])
    for scan, intents in expected.items():
        assert metadata.intentsforscan(scan, obsid=0) == intents
        for intent in intents:
            np.testing.assert_array_equal(metadata.scansforintent(intent, obsid=0), [scan])
    np.testing.assert_array_equal(metadata.scansforintent("CALIBRATE*"), [1, 3])
    np.testing.assert_array_equal(metadata.scansforintent("unmatched*"), [])
    with pytest.raises(RuntimeError, match="Intent absent is not present"):
        metadata.scansforintent("absent")
    with pytest.raises(RuntimeError, match="No matching scans found"):
        metadata.intentsforscan(4)
    with pytest.raises(RuntimeError, match="Observation ID 9 out of range"):
        metadata.scannumbers(obsid=9)
    if not native:
        with pytest.raises(NotImplementedError, match="array IDs for scan queries"):
            metadata.scannumbers(arrayid=0)
    assert metadata.done()
    if before is not None:
        assert stored_entries(source) == before


def test_msmetadata_keeps_equal_scan_numbers_separate_across_sessions(tmp_path):
    store = trial_store(tmp_path, "ms_trial.ps.zarr")
    first, second = store / "ms_trial_0", store / "ms_trial_1"
    shutil.copytree(first, second)
    attributes = json.loads((first / "zarr.json").read_text())["attributes"]
    update_attributes(second, observation_info={**attributes["observation_info"], "project_UID": "second"})
    first_intent, second_intent = "CALIBRATE_PHASE#ON_SOURCE", "OBSERVE_TARGET#ON_SOURCE"
    for dataset, intent in ((first, first_intent), (second, second_intent)):
        update_attributes(dataset / "scan_name", scan_intents=[intent])
        chunk = next(file for file in (dataset / "VISIBILITY/c").rglob("*") if file.is_file())
        chunk.write_bytes(b"invalid payload")

    metadata = tools.msmetadata()
    assert metadata.open(str(store))
    assert metadata.nobservations() == metadata.nscans() == 2
    np.testing.assert_array_equal(metadata.scannumbers(), [1])
    assert metadata.intentsforscan(1) == [first_intent, second_intent]
    for observation, intent in enumerate((first_intent, second_intent)):
        np.testing.assert_array_equal(metadata.scannumbers(obsid=observation), [1])
        assert metadata.intentsforscan(1, obsid=observation) == [intent]
        np.testing.assert_array_equal(metadata.scansforintent(intent, obsid=observation), [1])
        np.testing.assert_array_equal(metadata.scansforintent(intent, obsid=1 - observation), [])
    assert metadata.done()


@pytest.mark.parametrize("suffix", ["ms", "ps.zarr"])
def test_msmetadata_reads_acquired_times(tmp_path, suffix):
    store = trial_store(tmp_path, f"ms_trial.{suffix}")
    # Pinned CASA's TIME values for the twelve integrations.
    expected = 4895231290.733246 + 10.0 * np.arange(12)
    metadata = tools.msmetadata()
    assert metadata.open(str(store))
    for result in (metadata.timesforfield(0), metadata.timesforscan(1, obsid=0),
                   metadata.timesforscans([1]), metadata.timesforspws(),
                   metadata.timesforscan(1, perspw=True)["0"],
                   metadata.timesforspws([0, 0])["0"]):
        np.testing.assert_array_equal(result, expected, strict=True)
    with pytest.raises(RuntimeError, match="No matching scans found"):
        metadata.timesforscan(2)
    assert metadata.done()


def test_msmetadata_uses_only_occupied_times_and_requested_scan_runs(tmp_path):
    store = uncompressed_trial_msv4(tmp_path, time_chunk=1)
    dataset, = (path.parent for path in store.glob("*/WEIGHT"))
    weights = dataset / "WEIGHT/c"
    scans = dataset / "scan_name"
    write_labels(scans, ["1"] * 11 + ["2"])
    padded = np.full((1, 10, 8, 4), np.nan, dtype="<f4")
    (weights / "1/0/0/0").write_bytes(padded.tobytes())
    (weights / "10/0/0/0").write_bytes(padded.tobytes())
    padded[0, 0, 0, 0] = 0
    (weights / "0/0/0/0").write_bytes(padded.tobytes())
    (weights / "11/0/0/0").write_bytes(b"invalid weights in scan 2")
    for role in ("VISIBILITY", "FLAG"):
        for chunk in (dataset / role / "c").rglob("*"):
            if chunk.is_file():
                chunk.write_bytes(b"invalid payload")
    persisted = stored_entries(store)

    expected = 4895231290.733246 + 10.0 * np.array([0, *range(2, 10)])
    metadata = tools.msmetadata()
    assert metadata.open(str(store))
    np.testing.assert_array_equal(metadata.timesforscan(1), expected, strict=True)
    np.testing.assert_array_equal(metadata.timesforscans([1]), expected, strict=True)
    gap = 4895231300.733246
    np.testing.assert_array_equal(metadata.fieldsfortimes(expected[0]), np.array([0]), strict=True)
    np.testing.assert_array_equal(metadata.fieldsfortimes(gap), np.array([], dtype=np.int64), strict=True)
    np.testing.assert_array_equal(metadata.fieldsfortimes(gap, tol=10), np.array([0]), strict=True)
    np.testing.assert_array_equal(metadata.timesforintent("unknown"), np.array([], dtype=np.float64), strict=True)
    with pytest.raises(RuntimeError, match="Tolerance cannot be less than zero"):
        metadata.fieldsfortimes(gap, tol=-1)
    with pytest.raises(RuntimeError, match="decoded chunk"):
        metadata.timesforscan(2)
    with pytest.raises(NotImplementedError, match="array IDs for scan queries"):
        metadata.timesforscan(1, arrayid=0)
    assert metadata.done()
    assert stored_entries(store) == persisted

    (weights / "11/0/0/0").write_bytes(np.ones((1, 10, 8, 4), dtype="<f4").tobytes())
    expected = np.append(expected, 4895231400.733246)
    intent = "OBSERVE_TARGET#ON_SOURCE"
    update_attributes(scans, scan_intents=[intent])
    assert metadata.open(str(store))
    np.testing.assert_array_equal(metadata.timesforintent(intent), expected, strict=True)
    np.testing.assert_array_equal(metadata.timesforintent("OBSERVE*"), np.array([], dtype=np.float64), strict=True)
    np.testing.assert_array_equal(metadata.scansfortimes(gap), np.array([1]), strict=True)
    padded_end = 4895231390.733246
    np.testing.assert_array_equal(metadata.scansfortimes(padded_end), np.array([], dtype=np.int64), strict=True)
    # The symmetric interval touches the last acquired centre of scan 1 and the
    # first of scan 2 exactly, while the padded centre alone hits neither.
    np.testing.assert_array_equal(metadata.scansfortimes(padded_end, tol=10), np.array([1, 2]), strict=True)
    np.testing.assert_array_equal(metadata.scansfortimes(expected[-1]), np.array([2]), strict=True)
    with pytest.raises(NotImplementedError, match="array IDs for scan queries"):
        metadata.scansfortimes(gap, arrayid=0)
    assert metadata.done()

    shutil.rmtree(scans)
    assert metadata.open(str(store))
    np.testing.assert_array_equal(metadata.timesforfield(0), expected, strict=True)
    np.testing.assert_array_equal(metadata.timesforspws(0), expected, strict=True)
    with pytest.raises(NotImplementedError, match="partition without scan_name"):
        metadata.timesforscan(1)
    assert metadata.done()


def test_msmetadata_time_queries_use_the_attached_scan_coordinate(tmp_path):
    store = uncompressed_trial_msv4(tmp_path)
    coordinate, = store.glob("*/scan_name")
    metadata = tools.msmetadata()
    expected = 4895231290.733246 + 10.0 * np.arange(12)
    assert metadata.open(str(store))
    np.testing.assert_array_equal(metadata.timesforscan(1), expected, strict=True)
    generation = (store.stat().st_ino, store.stat().st_ctime_ns)

    write_labels(coordinate, ["2"] * 12)
    assert (store.stat().st_ino, store.stat().st_ctime_ns) == generation
    np.testing.assert_array_equal(metadata.scannumbers(), [1])
    np.testing.assert_array_equal(metadata.timesforscan(1), expected, strict=True)
    with pytest.raises(RuntimeError, match="No matching scans found"):
        metadata.timesforscan(2)
    assert metadata.done()

    assert metadata.open(str(store))
    np.testing.assert_array_equal(metadata.scannumbers(), [2])
    np.testing.assert_array_equal(metadata.timesforscan(2), expected, strict=True)
    assert metadata.done()


def test_msmetadata_scan_time_queries_skip_empty_time_grids(tmp_path):
    store = uncompressed_trial_msv4(tmp_path)
    original, = store.glob("*/WEIGHT")
    empty = store / "empty_time_grid"
    shutil.copytree(original.parent, empty)
    for header in empty.glob("*/zarr.json"):
        layout = json.loads(header.read_text())
        dimensions = layout.get("dimension_names", [])
        if "time" in dimensions:
            layout["shape"][dimensions.index("time")] = 0
            header.write_text(json.dumps(layout))

    metadata = tools.msmetadata()
    assert metadata.open(str(store))
    expected = 4895231290.733246 + 10.0 * np.arange(12)
    np.testing.assert_array_equal(metadata.timesforscan(1), expected, strict=True)
    np.testing.assert_array_equal(metadata.timesforscans([1]), expected, strict=True)
    np.testing.assert_array_equal(metadata.scansfortimes(expected[0]), [1])
    assert metadata.done()


def test_msmetadata_refuses_ambiguous_numeric_scan_names(tmp_path):
    store = uncompressed_trial_msv4(tmp_path)
    scan_name, = store.glob("*/scan_name")
    count, = json.loads((scan_name / "zarr.json").read_text())["shape"]
    write_labels(scan_name, ["01"] + ["1"] * (count - 1))
    metadata = tools.msmetadata()
    assert metadata.open(str(store))
    assert metadata.nscans() == 2
    for query in (metadata.scannumbers, lambda: metadata.intentsforscan(1),
                  lambda: metadata.timesforscan(1), lambda: metadata.scansfortimes(4895231290.733246)):
        with pytest.raises(NotImplementedError, match="distinct names for the same scan number"):
            query()
    assert metadata.done()
    write_labels(scan_name, ["calibration"] * count)
    assert metadata.open(str(store)) and metadata.nscans() == 1
    with pytest.raises(NotImplementedError, match="nonnumeric scan name"):
        metadata.scannumbers()
    assert metadata.done()
    shutil.rmtree(scan_name)
    assert metadata.open(str(store))
    assert metadata.intents() == []
    with pytest.raises(NotImplementedError, match="partition without scan_name"):
        metadata.nscans()
    assert metadata.done()


def test_msmetadata_msv4_prefers_nominal_wvr_and_reports_an_unstated_reference(tmp_path):
    store = trial_store(tmp_path, "ms_trial.ps.zarr")
    first, second = store / "ms_trial_0", store / "ms_trial_1"
    shutil.copytree(first, second)
    update_attributes(first / "frequency", spectral_window_name="WVR#NOMINAL_0")
    update_attributes(second / "frequency", spectral_window_name="WVR#OTHER_1")
    header = first / "frequency/zarr.json"
    contents = json.loads(header.read_text())
    del contents["attributes"]["reference_frequency"]
    header.write_text(json.dumps(contents))

    metadata = tools.msmetadata()
    assert metadata.open(str(store))
    assert metadata.nspw() == 2
    assert metadata.nspw(includewvr=False) == 1
    np.testing.assert_array_equal(metadata.wvrspws(), [0])
    assert metadata.nchan(0) == 8
    with pytest.raises(NotImplementedError, match=r"missing frequency.reference_frequency.*#1055"):
        metadata.reffreq(0)
    assert metadata.done()


def test_msmetadata_declared_telescope_and_multiple_observers_per_session(tmp_path):
    store = trial_store(tmp_path, "ms_trial.ps.zarr")
    first = store / "ms_trial_0"
    second = store / "ms_trial_1"
    shutil.copytree(first, second)
    first_info = json.loads((first / "zarr.json").read_text())["attributes"]["observation_info"]
    update_attributes(first, observation_info={**first_info, "observer": ["Ada", "Jocelyn"]})
    update_attributes(second, observation_info={
        **first_info, "project_UID": "second-project", "observer": ["Vera", "Henrietta"],
    })
    # The physical telescope coordinate in both copies still says VLA.
    update_attributes(second / "antenna_xds", overall_telescope_name="Second array")

    metadata = tools.msmetadata()
    assert metadata.open(str(store))
    assert metadata.nobservations() == 2
    assert metadata.projects() == [PROJECT, "second-project"]
    assert metadata.observers() == ["Ada, Jocelyn", "Vera, Henrietta"]
    assert metadata.observatorynames() == ["VLA", "Second array"]

    # An optional declaration may be absent while the other queries work.
    header = second / "antenna_xds/zarr.json"
    missing = json.loads(header.read_text())
    del missing["attributes"]["overall_telescope_name"]
    header.write_text(json.dumps(missing))
    assert metadata.observatorynames() == ["VLA", "Second array"]
    assert metadata.open(str(store))
    assert metadata.nobservations() == 2
    with pytest.raises(NotImplementedError, match="overall_telescope_name"):
        metadata.observatorynames()


def test_msmetadata_alias_and_replaced_directory_require_reopen(tmp_path):
    original = trial_store(tmp_path, "ms_trial.ps.zarr")
    alias = tmp_path / "metadata-link"
    alias.symlink_to(original.name, target_is_directory=True)
    replacement = tmp_path / "replacement.ps.zarr"
    shutil.copytree(original, replacement)
    dataset = replacement / "ms_trial_0"
    info = json.loads((dataset / "zarr.json").read_text())["attributes"]["observation_info"]
    update_attributes(dataset, observation_info={**info, "project_UID": "replacement"})
    before, after = stored_entries(original), stored_entries(replacement)

    metadata = tools.msmetadata()
    assert metadata.open(str(alias))
    assert metadata.name() == str(alias)
    assert metadata.projects() == [PROJECT]
    assert metadata.nrows() == 120.0
    displaced = tmp_path / "displaced.ps.zarr"
    original.rename(displaced)
    replacement.rename(original)
    with pytest.raises(RuntimeError, match="MSv4 catalogue directory changed"):
        metadata.projects()
    with pytest.raises(RuntimeError, match="MSv4 catalogue directory changed"):
        metadata.nrows()
    assert metadata.name() == str(alias)
    assert metadata.close()
    assert metadata.open(str(alias))
    assert metadata.projects() == ["replacement"]
    assert metadata.nrows() == 120.0
    assert metadata.done()
    assert stored_entries(displaced) == before
    assert stored_entries(original) == after


@pytest.mark.parametrize("suffix", ["ms", "ps.zarr"])
def test_msmetadata_counts_physical_bandwidth_in_descending_channels(tmp_path, suffix):
    source = trial_store(tmp_path, f"mssel_test_small.{suffix}", fixtures=FIXTURES if suffix == "ms" else TRIAL)
    metadata = tools.msmetadata()
    assert metadata.open(str(source))
    # The native and XRADIO flag cells are identical by frequency. CASA
    # mistakenly subtracts the usable bandwidth of two descending rows.
    for autoc in (True, False):
        assert metadata.nrows(autoc=autoc) == 1058.0
        assert metadata.nrows(autoc=autoc, flagged=False) == 689.9921875
    assert metadata.done()


def test_msmetadata_row_totals_and_fractions_with_autocorrelations(tmp_path):
    source = trial_store(tmp_path, "ms_trial.ms")
    table = tools.table()
    assert table.open(str(source), nomodify=False)
    first, second = table.getcol("ANTENNA1"), table.getcol("ANTENNA2").copy()
    _, auto = np.unique(table.getcol("TIME"), return_index=True)
    assert len(auto) == 12 and np.all(first != second)
    second[auto] = first[auto]
    assert table.putcol("ANTENNA2", second)
    cross = np.flatnonzero(first != second)
    flags = np.zeros_like(table.getcol("FLAG"))
    flags[0, :2, auto[0]] = True
    flags[1, :, cross[0]] = True
    flags[:, :, cross[1]] = True
    assert table.putcol("FLAG", flags)
    assert table.putcol("FLAG_ROW", np.zeros(120, dtype=bool))
    assert table.done()

    msv4 = tmp_path / "row-count.ps.zarr"
    converted = tasks.msconvert(vis=source, outputvis=msv4, outformat="msv4", withpointing=False)
    assert converted.successful, converted.describe()
    metadata = tools.msmetadata()
    for path in (source, msv4):
        assert metadata.open(str(path))
        assert metadata.nrows() == 120.0
        assert metadata.nrows(autoc=False) == 108.0
        assert metadata.nrows(flagged=False) == 118.6875
        assert metadata.nrows(autoc=False, flagged=False) == 106.75
        assert metadata.done()


def test_msmetadata_counts_padding_and_reads_flag_payload_only_when_needed(tmp_path):
    source = uncompressed_trial_msv4(tmp_path)
    weight, = source.glob("*/WEIGHT")
    flag = weight.parent / "FLAG"
    shape = (12, 10, 8, 4)
    weights = np.ones(shape, dtype="<f4")
    weights[0, 0] = 0.0
    weights[0, 0, 0, 0] = np.nan
    weights[0, 1] = np.nan
    raw_flags = np.zeros(shape, dtype=np.uint8)
    raw_flags[0, 2, 0, 1] = 1
    (weight / "c/0/0/0/0").write_bytes(weights.tobytes())
    (flag / "c/0/0/0/0").write_bytes(raw_flags.tobytes())
    chunk = next(file for file in (weight.parent / "VISIBILITY/c").rglob("*") if file.is_file())
    chunk.write_bytes(b"invalid payload")
    before = stored_entries(source)

    metadata = tools.msmetadata()
    assert metadata.open(str(source))
    assert metadata.nrows() == metadata.nrows(autoc=False) == 119.0
    assert metadata.nrows(flagged=False) == 118.96875
    assert metadata.done()
    assert stored_entries(source) == before

    (flag / "c/0/0/0/0").write_bytes(b"invalid payload")
    assert metadata.open(str(source))
    assert metadata.nrows() == 119.0
    with pytest.raises(RuntimeError, match="decoded chunk"):
        metadata.nrows(flagged=False)
    assert metadata.done()


def test_msmetadata_skips_partitions_with_empty_sample_axes(tmp_path):
    store = uncompressed_trial_msv4(tmp_path)
    weight, = store.glob("*/WEIGHT")
    original = weight.parent
    (weight / "c/0/0/0/0").write_bytes(np.ones((12, 10, 8, 4), dtype="<f4").tobytes())
    (original / "FLAG/c/0/0/0/0").write_bytes(bytes(12 * 10 * 8 * 4))
    for coordinate, payload_axis in (("frequency", 2), ("polarization", 3)):
        empty = store / f"empty_{coordinate}"
        shutil.copytree(original, empty)
        update_attributes(empty / "frequency", spectral_window_name=empty.name)
        for variable, axis in ((coordinate, 0), ("VISIBILITY", payload_axis),
                               ("WEIGHT", payload_axis), ("FLAG", payload_axis)):
            header = empty / variable / "zarr.json"
            metadata = json.loads(header.read_text())
            metadata["shape"][axis] = 0
            header.write_text(json.dumps(metadata))

    metadata = tools.msmetadata()
    assert metadata.open(str(store))
    assert metadata.nspw() == 3
    assert metadata.nrows() == metadata.nrows(flagged=False) == 120.0
    assert sorted(len(times) for times in metadata.timesforspws().values()) == [0, 0, 12]
    assert metadata.done()


def test_msmetadata_field_window_membership_uses_only_acquired_weights(tmp_path):
    store = uncompressed_trial_msv4(tmp_path)
    original, = store.glob("*/WEIGHT")
    padded = store / "padded_window"
    shutil.copytree(original.parent, padded)
    update_attributes(padded / "frequency", spectral_window_name="PAD_ONLY")
    weights = np.full((12, 10, 8, 4), np.nan, dtype="<f4")
    padding_chunk = padded / "WEIGHT/c/0/0/0/0"
    padding_chunk.write_bytes(weights.tobytes())
    weights[0, 0, 0, 0] = 0.0
    (original / "c/0/0/0/0").write_bytes(weights.tobytes())
    for partition in (original.parent, padded):
        for role in ("FLAG", "VISIBILITY"):
            chunk = next(path for path in (partition / role / "c").rglob("*") if path.is_file())
            chunk.write_bytes(b"invalid payload")
    before = stored_entries(store)

    metadata = tools.msmetadata()
    assert metadata.open(str(store))
    names = metadata.namesforspws()
    assert len(names) == 2
    unused = names.index("PAD_ONLY")
    acquired = 1 - unused
    field, = metadata.fieldnames()
    np.testing.assert_array_equal(metadata.fieldsforspw(acquired), np.array([0]), strict=True)
    assert list(metadata.fieldsforspw(acquired, asnames=True)) == [field]
    assert metadata.fieldsforspw(unused).size == 0
    assert metadata.fieldsforspw(unused, asnames=True).size == 0
    for selector in (0, field, field.encode()):
        np.testing.assert_array_equal(metadata.spwsforfield(selector), np.array([acquired]), strict=True)
    with pytest.raises(RuntimeError, match="Unknown field"):
        metadata.spwsforfield("unmatched")
    with pytest.raises(RuntimeError, match="Spectral window ID .* out of range"):
        metadata.fieldsforspw(2)
    membership = metadata.spwsforfields()
    assert list(membership) == ["0"]
    np.testing.assert_array_equal(membership["0"], np.array([acquired], dtype=np.uint64), strict=True)
    catalogue = metadata.spwsfornames(np.array(["PAD_ONLY", "unknown"]))
    assert list(catalogue) == ["PAD_ONLY"]
    np.testing.assert_array_equal(catalogue["PAD_ONLY"], np.array([unused], dtype=np.uint64), strict=True)
    assert metadata.done()
    assert stored_entries(store) == before

    padding_chunk.write_bytes(b"invalid weights in unrelated window")
    assert metadata.open(str(store))
    np.testing.assert_array_equal(metadata.fieldsforspw(acquired), [0])
    assert set(metadata.spwsfornames()) == set(names)
    with pytest.raises(RuntimeError, match="decoded chunk"):
        metadata.fieldsforspw(unused)
    assert metadata.done()


def test_msmetadata_one_explicit_session_across_constituent_telescopes(tmp_path):
    store = trial_store(tmp_path, "ms_trial.ps.zarr")
    first = store / "ms_trial_0"
    second = store / "ms_trial_1"
    shutil.copytree(first, second)
    coordinate = second / "antenna_xds/telescope_name"
    header = coordinate / "zarr.json"
    layout = json.loads(header.read_text())
    assert layout["codecs"][0]["name"] == "bytes"
    assert layout["chunk_grid"]["configuration"]["chunk_shape"] == layout["shape"]
    width = layout["data_type"]["configuration"]["length_bytes"]
    layout["codecs"] = layout["codecs"][:1]
    header.write_text(json.dumps(layout))
    names = ["ACA", *(["VLA"] * (layout["shape"][0] - 1))]
    (coordinate / "c/0").write_bytes(b"".join(
        name.encode("utf-32-le").ljust(width, b"\0") for name in names
    ))

    first_times = 4895231290.733246 + 10.0 * np.arange(12)
    second_times = first_times + 1000.0
    time_header = second / "time/zarr.json"
    time_layout = json.loads(time_header.read_text())
    assert time_layout["chunk_grid"]["configuration"]["chunk_shape"] == [12]
    assert time_layout["codecs"][0]["name"] == "bytes"
    time_layout["codecs"] = time_layout["codecs"][:1]
    time_header.write_text(json.dumps(time_layout))
    (second / "time/c/0").write_bytes((second_times - 40587 * 86400).astype("<f8").tobytes())

    metadata = tools.msmetadata()
    assert metadata.open(str(store))
    # Without an explicit identity, keep the established telescope distinction.
    assert metadata.nobservations() == 2
    np.testing.assert_array_equal(metadata.timesforscan(1, obsid=0), first_times, strict=True)
    np.testing.assert_array_equal(metadata.timesforscan(1, obsid=1), second_times, strict=True)
    gap = first_times[0] + 500.0
    assert metadata.scansfortimes(gap).size == 0
    assert metadata.scansfortimes(second_times[0], obsid=0).size == 0
    np.testing.assert_array_equal(metadata.scansfortimes(second_times[0], obsid=1), [1])
    info = json.loads((first / "zarr.json").read_text())["attributes"]["observation_info"]
    info.update(session_reference_UID="uid://A001/X1/X3", execution_block_UID="uid://A001/X1/X2")
    for dataset in (first, second):
        update_attributes(dataset, observation_info=info)
    assert metadata.open(str(store))
    assert metadata.nobservations() == 1
    assert metadata.projects() == [PROJECT]
    assert metadata.observers() == ["casa-rs"]
    assert metadata.observatorynames() == ["VLA"]
    np.testing.assert_array_equal(
        metadata.timesforscan(1, obsid=0), np.concatenate((first_times, second_times)), strict=True
    )
    np.testing.assert_array_equal(metadata.scansfortimes(gap, obsid=0), [1])

    # The same session cannot supply two contradictory overall declarations.
    update_attributes(second / "antenna_xds", overall_telescope_name="ACA")
    assert metadata.open(str(store))
    assert metadata.nobservations() == 1
    with pytest.raises(NotImplementedError, match="consistent declared overall_telescope_name"):
        metadata.observatorynames()
