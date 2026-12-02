#!/usr/bin/env python3
# SPDX-License-Identifier: LGPL-3.0-or-later
"""Record CASA 6.7.6.14 solutions on synthetic VLBI visibilities."""

import argparse
from contextlib import chdir
import json
from pathlib import Path
import tarfile
import tempfile

import casatasks as casa
import numpy as np

from calibration_smoothcal_oracle import opened
from fringefit_oracle import (
    apply,
    change_reference_fixture,
    check_global,
    dispersion_fixture,
    duplicate_spectral_window,
    solve,
    source,
)
from record_polcal_regression import omit_lock


def record_case(root, archive, name, vis, options, *, law=None,
                zero_rates=False, apply_options=None):
    product = solve(root, vis, casa.fringefit, name, **options)
    if law is not None:
        check_global(product, law, zero_rates)
    with opened(product) as table:
        result = {column: table.getcol(column) for column in (
            "ANTENNA1", "ANTENNA2", "FIELD_ID", "SPECTRAL_WINDOW_ID", "SCAN_NUMBER",
            "OBSERVATION_ID", "INTERVAL", "TIME", "FPARAM", "FLAG", "SNR", "PARAMERR",
        )}
        result["VisCal"] = table.getkeyword("VisCal")
    with opened(product / "SPECTRAL_WINDOW") as table:
        for column in ("CHAN_FREQ", "REF_FREQUENCY", "CHAN_WIDTH", "NUM_CHAN"):
            result[column] = table.getcol(column)
    if apply_options is not None:
        data, flags = apply(root, vis, casa.applycal, product, f"{name}-applied", **apply_options)
        result["CORRECTED_DATA"] = data
        result["corrected_flags"] = flags
    outcome = root / f"{name}.npz"
    metadata = {"vis": vis.name, "solve": options, "apply": apply_options}
    np.savez(outcome, **result, options=json.dumps(metadata))
    archive.add(outcome, arcname=outcome.name)


def record(root, archive):
    vis, law = source(root)
    switching = change_reference_fixture(root, vis)
    multiband = duplicate_spectral_window(root, vis, law[1])
    dispersive, _ = dispersion_fixture(root, vis, law)
    for fixture in (vis, switching, multiband, dispersive):
        archive.add(fixture, arcname=fixture.name, filter=omit_lock)

    record_case(root, archive, "fft", vis, {"globalsolve": False}, apply_options={})
    record_case(root, archive, "global", vis, {}, law=law, apply_options={})
    record_case(root, archive, "zero-rates", vis, {"zerorates": True}, law=law,
                zero_rates=True, apply_options={})
    record_case(root, archive, "phase-only", vis, {"paramactive": [False, False, False]})
    record_case(root, archive, "noncontiguous", vis, {
        "spw": "0:0~9;15~24", "globalsolve": False,
    })
    record_case(root, archive, "low-snr", vis, {"minsnr": 1e8})
    record_case(root, archive, "reference-switch", switching, {
        "solint": "47s", "refant": "A0,A1", "corrdepflags": True,
    })
    for combination in ("stokes", "parallel"):
        record_case(root, archive, combination, switching, {
            "corrcomb": combination, "corrdepflags": True,
        })
    for concatenate in (True, False):
        record_case(root, archive, f"multiband-{concatenate}", multiband, {
            "spw": "0,1", "combine": "spw", "concatspws": concatenate,
        }, apply_options={"spwmap": [[0, 0]]})
    record_case(root, archive, "dispersion", dispersive,
                {"paramactive": [True, True, True]}, apply_options={})


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("output", type=Path)
    args = parser.parse_args()
    if casa.version_string() != "6.7.6.14":
        raise RuntimeError("record this fixture with CASA 6.7.6.14")
    with tempfile.TemporaryDirectory(dir=args.output.resolve().parent) as work:
        output = args.output.resolve()
        with chdir(work), tarfile.open(output, "w:xz") as archive:
            record(Path(work), archive)


if __name__ == "__main__":
    main()
