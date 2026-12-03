#!/usr/bin/env python3
# SPDX-License-Identifier: LGPL-3.0-or-later
"""Freeze Linux CASA 6.7.6.14 radiometer factors and applied phases."""

import argparse
from contextlib import chdir
import json
import os
from pathlib import Path
import platform
import tarfile
import tempfile
from unittest.mock import patch

import casatasks as casa
from casatools import wvr
import numpy as np

from applycal_oracle import copy_ms
from calibration_smoothcal_oracle import opened
from record_polcal_regression import omit_lock
from wvrgcal_options_oracle import segment_observation
from wvrgcal_oracle import fixture


def record_case(root, archive, vis, name, options, *, tool=False, apply=False):
    caltable = root / f"{name}.cal"
    arguments = dict(usefieldtab=True, wvrspw=[1]) | options
    if tool:
        report = dict(status=wvr().gcal(str(vis), str(caltable),
                                        logfile=str(root / f"{name}.log"), **arguments))
    else:
        report = casa.wvrgcal(str(vis), str(caltable), **arguments)
    with opened(caltable) as table:
        result = {column: table.getcol(column) for column in (
            "TIME", "FIELD_ID", "SPECTRAL_WINDOW_ID", "ANTENNA1", "ANTENNA2", "INTERVAL",
            "SCAN_NUMBER", "OBSERVATION_ID", "CPARAM", "FLAG", "PARAMERR", "SNR",
        )}
    if apply:
        corrected = root / f"{name}-applied.ms"
        copy_ms(vis, corrected)
        casa.applycal(str(corrected), spw="0", gaintable=[str(caltable)], calwt=False,
                      flagbackup=False)
        with opened(corrected) as table:
            rows = np.flatnonzero(table.getcol("DATA_DESC_ID") == 0)
            for column in ("CORRECTED_DATA", "FLAG"):
                result[f"applied_{column}"] = np.stack(
                    [table.getcell(column, int(row)) for row in rows]
                )
    for key, value in report.items():
        result[f"report_{key}"] = np.asarray(value)
    result["metadata"] = json.dumps({"vis": vis.name, "options": arguments, "tool": tool})
    outcome = root / f"{name}.npz"
    np.savez(outcome, **result)
    archive.add(outcome, arcname=outcome.name)


def record(root, archive):
    radiometer = root / "radiometer.ms"
    fixture(radiometer)
    segmented = root / "segmented.ms"
    copy_ms(radiometer, segmented)
    segment_observation(segmented)
    for vis in (radiometer, segmented):
        archive.add(vis, arcname=vis.name, filter=omit_lock)

    record_case(root, archive, radiometer, "seed-0", {"rseed": 0}, apply=True)
    record_case(root, archive, radiometer, "seed-27", {"rseed": 27}, apply=True)
    for continuum in (False, True):
        record_case(root, archive, radiometer, f"continuum-{continuum}",
                    {"cont": continuum}, tool=True)
    cases = {
        "segmented": {},
        "pointing": {"usefieldtab": False},
        "two-fits": {"segsource": False, "nsol": 2},
        "time-offset": {"toffset": -1.},
        "source-flag": {"sourceflag": ["FLUX"]},
        "tied-sources": {"tie": "0,1"},
        "smooth-scale": {"smooth": "7s", "scale": .8},
        "dispersed-window": {"disperse": True, "spw": 0, "reversespw": "0"},
        "good-fraction": {"mingoodfrac": .5, "refant": "4"},
        "antenna-distance": {"wvrflag": ["0", "DA02"], "refant": ["DA02", "2"],
                             "maxdistm": 80., "minnumants": 2, "mingoodfrac": .5},
    }
    # Deliberately use a small, sloped test table that brackets the science band.
    # The packaged test needs only the branch-local fixture.
    dispersion = root / "libair-ddefault.csv"
    dispersion.write_text("9.0e10, 0.012\n1.0e11, 0.028\n1.9e11, 0.05\n")
    archive.add(dispersion, arcname=dispersion.name)
    with patch.dict(os.environ, {"WVRGCAL_DISPDIR": str(root)}):
        for name, arguments in cases.items():
            record_case(root, archive, segmented, name, arguments)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("output", type=Path)
    args = parser.parse_args()
    if (platform.system(), platform.machine(), casa.version_string()) != ("Linux", "x86_64", "6.7.6.14"):
        raise RuntimeError("record this fixture with CASA 6.7.6.14 on Linux x86_64")
    # The macOS CASA build returns different seeded retrievals on these inputs.
    output = args.output.resolve()
    with tempfile.TemporaryDirectory(dir=output.parent) as work:
        with chdir(work), tarfile.open(output, "w:xz") as archive:
            record(Path(work), archive)


if __name__ == "__main__":
    main()
