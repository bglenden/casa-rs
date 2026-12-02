#!/usr/bin/env python3
# SPDX-License-Identifier: LGPL-3.0-or-later
"""Record CASA 6.7.6.14 atmosphere corrections on synthetic TP spectra."""

import argparse
from contextlib import chdir
import json
import os
from pathlib import Path
from shutil import rmtree
import tarfile
import tempfile

import casatasks as casa
import numpy as np

from calibration_smoothcal_oracle import opened
from record_polcal_regression import omit_lock

META = ("DATA_DESC_ID", "TIME", "SCAN_NUMBER", "FIELD_ID", "STATE_ID", "ANTENNA1",
        "ANTENNA2", "OBSERVATION_ID", "FLAG_ROW", "WEIGHT", "SIGMA")


def observation(source, vis):
    # Keep the weather and pointing metadata from the upstream CASA test data.
    # Replace the observational spectra with a deterministic complex continuum.
    with opened(source) as original:
        selection = original.query("SCAN_NUMBER == 7")
        try:
            selection.copy(str(vis), deep=True, valuecopy=True).close()
        finally:
            selection.close()
    # The portable view copy can leave these ID subtables empty on disk.
    # Keep the original rows so the preserved MAIN identifiers remain valid.
    for name in ("DATA_DESCRIPTION", "POLARIZATION", "PROCESSOR", "STATE"):
        rmtree(vis / name)
        with opened(source / name) as subtable:
            subtable.copy(str(vis / name), deep=True, valuecopy=True).close()
    with opened(vis, True) as table:
        for row in range(table.nrows()):
            shape = table.getcell("DATA", row).shape
            channel = np.arange(shape[1], dtype=np.float32)
            real = 3. + .001 * channel + .01 * (row % 7)
            spectrum = np.broadcast_to(real + .25j, shape).astype(np.complex64)
            table.putcell("DATA", row, spectrum)
        table.flush()


def record_case(root, archive, vis, name, options):
    product = root / f"{name}.ms"
    assert casa.sdatmcor(str(vis), outfile=str(product), **options) is None
    with opened(product) as table:
        result = {key: table.getcol(key) for key in META}
        for window in np.unique(result["DATA_DESC_ID"]):
            rows = table.query(f"DATA_DESC_ID == {window}")
            try:
                for column in ("DATA", "FLAG"):
                    result[f"{window}_{column}"] = rows.getcol(column)
            finally:
                rows.close()
    result["options"] = json.dumps(options)
    path = root / f"{name}.npz"
    np.savez(path, **result)
    archive.add(path, arcname=path.name)


def record(root, archive, source):
    vis = root / "atmosphere-input.ms"
    observation(source, vis)
    archive.add(vis, arcname=vis.name, filter=omit_lock)
    record_case(root, archive, vis, "default", {})
    record_case(root, archive, vis, "selected-window", {"spw": "19", "outputspw": "19,23"})
    record_case(root, archive, vis, "scaled", {"gainfactor": {"19": 1.35, "23": .65}})
    record_case(root, archive, vis, "profile", {
        "atmdetail": True, "atmtype": 3, "altitude": "5.05km", "temperature": "273K",
        "pressure": "0.55bar", "humidity": 20., "pwv": "500um", "dtem_dh": "-5K/km",
        "h0": 2.5, "dp": "8mbar", "dpm": 1.15, "layerboundaries": [5400., 6200.],
        "layertemperature": "255K,247K",
    })


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("source", type=Path, help="CASA casatestdata measurementset/almasd/X320b_sel2.ms")
    parser.add_argument("output", type=Path)
    args = parser.parse_args()
    if casa.version_string() != "6.7.6.14":
        raise RuntimeError("record this fixture with CASA 6.7.6.14")
    source, output = args.source.resolve(), args.output.resolve()
    os.environ.setdefault("OMP_NUM_THREADS", "2")
    with tempfile.TemporaryDirectory(dir=output.parent) as work:
        with chdir(work), tarfile.open(output, "w:xz") as archive:
            record(Path(work), archive, source)


if __name__ == "__main__":
    main()
