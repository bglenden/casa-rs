# SPDX-License-Identifier: LGPL-3.0-or-later
"""Installed, CLI-free metadata reads from the pinned MS trial pair."""

import json
from pathlib import Path
import shutil
import sys
import tarfile

import pytest

from casars import tools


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

    with pytest.raises(RuntimeError, match="Antenna ID 5 out of range"):
        metadata.antennanames(5)
    for operation in (
        lambda: metadata.antennastations(obsid=0),
        lambda: metadata.antennastations("W08_W08"),
        metadata.nrows,
        metadata.nstates,
        metadata.nspw,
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
