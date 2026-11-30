# SPDX-License-Identifier: LGPL-3.0-or-later
"""Installed, CLI-free metadata reads from the pinned MS trial pair."""

import json
from pathlib import Path
import shutil
import sys
import tarfile

import numpy as np
import pytest

from casars import tools
from test_msexplore_formats import FIXTURES, trial_store


TRIAL = (
    Path(__file__).resolve().parents[4]
    / "libs/casacore/casa-ms/tests/fixtures/ms_trial"
)
STATIONS = ["W08", "W16", "W24", "W32", "W40"]
MSV4_ANTENNAS = [f"{station}_{station}" for station in STATIONS]
PROJECT = "casa-rs-ms-trial"


def unpack(directory, name):
    with tarfile.open(TRIAL / f"{name}.tgz") as archive:
        options = {"filter": "data"} if sys.version_info >= (3, 12) else {}
        archive.extractall(directory, **options)
    return directory / name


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
    native = unpack(tmp_path, "ms_trial.ms")
    store = unpack(tmp_path, "ms_trial.ps.zarr")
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
        metadata.nrows,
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


def test_msmetadata_msv4_prefers_nominal_wvr_and_reports_an_unstated_reference(tmp_path):
    store = unpack(tmp_path, "ms_trial.ps.zarr")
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
    store = unpack(tmp_path, "ms_trial.ps.zarr")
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
    original = unpack(tmp_path, "ms_trial.ps.zarr")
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
    displaced = tmp_path / "displaced.ps.zarr"
    original.rename(displaced)
    replacement.rename(original)
    with pytest.raises(RuntimeError, match="MSv4 catalogue directory changed"):
        metadata.projects()
    assert metadata.name() == str(alias)
    assert metadata.close()
    assert metadata.open(str(alias))
    assert metadata.projects() == ["replacement"]
    assert metadata.done()
    assert stored_entries(displaced) == before
    assert stored_entries(original) == after


def test_msmetadata_one_explicit_session_across_constituent_telescopes(tmp_path):
    store = unpack(tmp_path, "ms_trial.ps.zarr")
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

    metadata = tools.msmetadata()
    assert metadata.open(str(store))
    # Without an explicit identity, keep the established telescope distinction.
    assert metadata.nobservations() == 2
    info = json.loads((first / "zarr.json").read_text())["attributes"]["observation_info"]
    info.update(session_reference_UID="uid://A001/X1/X3", execution_block_UID="uid://A001/X1/X2")
    for dataset in (first, second):
        update_attributes(dataset, observation_info=info)
    assert metadata.open(str(store))
    assert metadata.nobservations() == 1
    assert metadata.projects() == [PROJECT]
    assert metadata.observers() == ["casa-rs"]
    assert metadata.observatorynames() == ["VLA"]

    # The same session cannot supply two contradictory overall declarations.
    update_attributes(second / "antenna_xds", overall_telescope_name="ACA")
    assert metadata.open(str(store))
    assert metadata.nobservations() == 1
    with pytest.raises(NotImplementedError, match="consistent declared overall_telescope_name"):
        metadata.observatorynames()
