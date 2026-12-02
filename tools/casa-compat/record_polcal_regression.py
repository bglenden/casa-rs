#!/usr/bin/env python3
# SPDX-License-Identifier: LGPL-3.0-or-later
"""Record compact CASA 6.7.6.14 polarization leakage regression fixtures."""

import argparse
from pathlib import Path
import tarfile
import tempfile

import casatasks as casa
import numpy as np

from applycal_oracle import copy_ms
from calibration_leakage_apply_oracle import LEAKAGE, make_table
from calibration_smoothcal_oracle import opened
from polcal_leakage_solve_oracle import plant, put_observations


def record_basis(work, archive, label, basis, *, general=False):
    root = work / label
    root.mkdir()
    vis, leakage, _, stokes, sky = plant(root, basis)
    if general:
        leakage = root / "full-leakage.cal"
        with opened(vis) as table:
            epoch = float(table.getcol("TIME").min())
        make_table(vis, leakage, "Dfgen Jones", LEAKAGE, epoch)
    observed = put_observations(vis, sky, [leakage])
    rng = np.random.default_rng(645 if general else 1522)
    amplitude = .003 if general else .002
    noise = amplitude * (rng.normal(size=observed.shape) + 1j * rng.normal(size=observed.shape))
    with opened(vis, True) as table:
        table.putcol("DATA", observed + noise.astype(np.complex64))
    archive.add(vis, arcname=f"{label}/input.ms", filter=omit_lock)

    modes = ("Dgen", "Dfgen", "Dgen+QU", "Dfgen+QU", "Dgen+X", "Dfgen+X") if general else (
        "D", "Df", "Df-binned", "Dlls",
    )
    for name in modes:
        options = (
            dict(poltype="Df", spw="0:2~6", solint="inf,2chan")
            if name == "Df-binned" else dict(poltype=name, smodel=stokes)
        )
        caltable = root / f"{name}.cal"
        casa.polcal(str(vis), str(caltable), field="0", refant="A0", **options)
        with opened(caltable) as table:
            assert table.nrows() > 0
            reference = {
                key: table.getcol(key) for key in (
                    "ANTENNA1", "ANTENNA2", "FIELD_ID", "SPECTRAL_WINDOW_ID",
                    "SCAN_NUMBER", "OBSERVATION_ID", "FLAG", "CPARAM", "PARAMERR",
                    "SNR", "TIME", "INTERVAL",
                )
            }
            reference["subtype"] = table.info()["subType"]
        with opened(caltable / "SPECTRAL_WINDOW") as spw:
            reference["frequencies"] = spw.getcell("CHAN_FREQ", 0)

        if name != "Df-binned":
            corrected = root / f"{name}-corrected.ms"
            copy_ms(vis, corrected)
            casa.applycal(str(corrected), field="0", gaintable=[str(caltable)],
                          parang=True, calwt=False, flagbackup=False)
            with opened(corrected) as table:
                selected = table.getcol("FIELD_ID") == 0
                reference["corrected"] = table.getcol("CORRECTED_DATA")[..., selected]
                reference["applied_flags"] = table.getcol("FLAG")[..., selected]

        reference_path = root / f"{name}.npz"
        np.savez(reference_path, **reference)
        archive.add(reference_path, arcname=f"{label}/{name}.npz")


def omit_lock(entry):
    return None if Path(entry.name).name == "table.lock" else entry


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("output", type=Path)
    args = parser.parse_args()
    if casa.version_string() != "6.7.6.14":
        raise RuntimeError("record this fixture with CASA 6.7.6.14")
    with tempfile.TemporaryDirectory(dir=args.output.resolve().parent) as root:
        with tarfile.open(args.output, "w:gz") as archive:
            for label, basis in (("linear", "XX XY YX YY"), ("circular", "RR RL LR LL")):
                record_basis(Path(root), archive, label, basis)
                record_basis(Path(root), archive, f"{label}-general", basis, general=True)


if __name__ == "__main__":
    main()
