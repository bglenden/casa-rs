#!/usr/bin/env python3
# SPDX-License-Identifier: LGPL-3.0-or-later
"""Record CASA 6.7.6.14 time-spline gain solutions and applied visibilities."""

import argparse
from contextlib import chdir
import json
from pathlib import Path
import tarfile
import tempfile

import casatasks as casa
import numpy as np

from calibration_smoothcal_oracle import opened
from gspline_oracle import apply, check_science, solve, source
from record_polcal_regression import omit_lock


def record_case(root, archive, vis, name, mode, options, *, planted=None):
    caltable, _ = solve(root, vis, casa.gaincal, name, mode, **options)
    if planted is not None:
        check_science(caltable, vis, planted, mode)
    with opened(caltable) as table:
        result = {name: table.getcol(name) for name in (
            "ANTENNA1", "FIELD_ID", "CAL_DESC_ID", "TIME", "POLY_MODE", "REF_ANT",
            "N_KNOTS_AMP", "N_KNOTS_PHASE", "N_POLY_AMP", "N_POLY_PHASE",
            "SPLINE_KNOTS_AMP", "SPLINE_KNOTS_PHASE", "POLY_COEFF_AMP", "POLY_COEFF_PHASE",
        )}
    corrected, flags = apply(root, vis, casa.applycal, caltable, f"{name}-apply")
    result["CORRECTED_DATA"] = corrected
    result["FLAG"] = flags
    result["metadata"] = json.dumps({"input": vis.parent.name, "mode": mode, "options": options})
    outcome = root / f"{name}.npz"
    np.savez(outcome, **result)
    archive.add(outcome, arcname=outcome.name)


def record(root, archive):
    inputs = (
        ("amplitude", "a", {}, {"splinetime": 60.}),
        ("phase", "p", {}, {"splinetime": 60.}),
        ("combined", "ap", {}, {"splinetime": 60.}),
        ("weighted", "ap", {"noisy": True}, {"splinetime": 60.}),
        ("wrapped", "p", {"noisy": True, "wraps": True},
         {"splinetime": 70., "npointaver": 4, "phasewrap": 145.}),
    )
    for name, mode, setup, options in inputs:
        case = root / name
        case.mkdir()
        vis, planted = source(case, mode, **setup)
        archive.add(vis, arcname=f"{name}/source.ms", filter=omit_lock)
        with chdir(case):
            record_case(root, archive, vis, name, mode, options,
                        planted=None if setup else planted)
    vis = root / "combined/source.ms"
    for name, options in (
        ("other-reference", {"refant": "A2", "splinetime": 60.}),
        ("preaveraged", {"preavg": 20., "splinetime": 60.}),
    ):
        record_case(root, archive, vis, name, "ap", options)
    with chdir(root / "wrapped"):
        record_case(root, archive, root / "wrapped/source.ms", "short-phase-average", "p",
                    {"splinetime": 70., "npointaver": 2, "phasewrap": 145.})


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("output", type=Path)
    args = parser.parse_args()
    if casa.version_string() != "6.7.6.14":
        raise RuntimeError("record this fixture with CASA 6.7.6.14")
    output = args.output.resolve()
    with tempfile.TemporaryDirectory(dir=output.parent) as work:
        with chdir(work), tarfile.open(output, "w:xz") as archive:
            record(Path(work), archive)


if __name__ == "__main__":
    main()
