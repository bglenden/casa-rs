# SPDX-License-Identifier: LGPL-3.0-or-later
"""Prepare MS trial stores and unpack CASA regression data into pytest workspaces."""

from contextlib import contextmanager
import json
from pathlib import Path
import sys
import tarfile

import numpy as np

from casars import tasks, tools


FIXTURES = Path(__file__).resolve().parents[4] / "libs/casacore/casa-ms/tests/fixtures"
TRIAL = FIXTURES / "ms_trial"


def _extract(path, directory):
    with tarfile.open(path) as archive:
        options = {"filter": "data"} if sys.version_info >= (3, 12) else {}
        archive.extractall(directory, **options)


def unpack_reference(directory, archive):
    _extract(Path(__file__).parent / "data" / archive, directory)
    return directory


def trial_store(directory, name, *, fixtures=TRIAL):
    _extract(fixtures / f"{name}.tgz", directory)
    return directory / name


@contextmanager
def opened(path, *, writable=False):
    table = tools.table()
    assert table.open(str(path), nomodify=not writable)
    try:
        yield table
    finally:
        assert table.close()


def read_columns(path, names):
    with opened(path) as reader:
        return {name: reader.getcol(name) for name in names}


def prepare_store(tmp_path, monkeypatch, store):
    trial_store(tmp_path, store)
    monkeypatch.chdir(tmp_path)


def prepare_multi_spw_stores(tmp_path, monkeypatch):
    prepare_store(tmp_path, monkeypatch, "ms_trial.ms")
    source = "ms_trial.ms"

    with opened(f"{source}/FIELD", writable=True) as table:
        assert table.copyrows(f"{source}/FIELD", startrowin=0, startrowout=1, nrow=1)
        assert table.putcell("NAME", 1, "second-field")

    with opened(f"{source}/SPECTRAL_WINDOW", writable=True) as table:
        assert table.copyrows(f"{source}/SPECTRAL_WINDOW", startrowin=0, startrowout=1, nrow=1)
        assert table.putcell("NAME", 0, "low_band")
        assert table.putcell("NAME", 1, "high_band")
        freq0 = table.getcell("CHAN_FREQ", 0)
        assert table.putcell("CHAN_FREQ", 1, freq0 + 1.0e9)
        assert table.putcell("REF_FREQUENCY", 1, float(table.getcell("REF_FREQUENCY", 0)) + 1.0e9)

    with opened(f"{source}/DATA_DESCRIPTION", writable=True) as table:
        assert table.copyrows(f"{source}/DATA_DESCRIPTION", startrowin=0, startrowout=1, nrow=1)
        assert table.putcell("SPECTRAL_WINDOW_ID", 1, 1)

    with opened(source, writable=True) as table:
        _, times = np.unique(table.getcol("TIME"), return_inverse=True)
        positions = times % 4
        for column, pattern in [
            ("FIELD_ID", [0, 1, 0, 1]),
            ("SCAN_NUMBER", [1, 2, 1, 2]),
            ("DATA_DESC_ID", [0, 0, 1, 1]),
        ]:
            assert table.putcol(column, np.array(pattern, dtype=np.int32)[positions])

    converted = "ms_trial_multi.ps.zarr"
    result = tasks.msconvert(vis=source, outputvis=converted, outformat="msv4", withpointing=False)
    assert result.successful, result.describe()
    return source, converted


def uncompressed_trial_msv4(tmp_path, *, time_chunk=0):
    source = trial_store(tmp_path, "ms_trial.ps.zarr")
    path = tmp_path / "trial.ps.zarr"
    result = tasks.msconvert(
        vis=source,
        outputvis=path,
        outformat="msv4",
        withpointing=False,
        codec="none",
        chunks=[time_chunk, 0, 0, 0],
    )
    assert result.successful, result.describe()
    return path


def zarr_metadata(node):
    return json.loads((node / "zarr.json").read_text())


def put_zarr_metadata(node, metadata):
    (node / "zarr.json").write_text(json.dumps(metadata))


def write_raw_coordinate(node, layout, data):
    assert layout["codecs"][0]["name"] == "bytes"
    layout["codecs"] = layout["codecs"][:1]
    put_zarr_metadata(node, layout)
    (node / "c/0").write_bytes(data)


def write_labels(node, labels):
    layout = zarr_metadata(node)
    assert layout["shape"] == layout["chunk_grid"]["configuration"]["chunk_shape"] == [len(labels)]
    encoded = [label.encode("utf-32-le") for label in labels]
    width = max(map(len, encoded))
    layout["data_type"]["configuration"]["length_bytes"] = width
    write_raw_coordinate(node, layout, b"".join(label.ljust(width, b"\x00") for label in encoded))
