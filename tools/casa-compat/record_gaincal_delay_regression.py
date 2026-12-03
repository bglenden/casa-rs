#!/usr/bin/env python3
# SPDX-License-Identifier: LGPL-3.0-or-later
"""Record CASA 6.7.6.14 K and KCROSS solves on synthetic phase slopes."""

import argparse
from pathlib import Path
import tarfile
import tempfile

import casatasks as casa
import numpy as np

from calibration_smoothcal_oracle import opened
from gaincal_delay_oracle import copy_ms, delay_data, solutions
from record_polcal_regression import omit_lock


def record_window(work, archive, family, window, width):
    name = f"{family}-{window}"
    root = work / name
    root.mkdir()
    vis = root / "input.ms"
    delay_data(vis, family, width)
    archive.add(vis, arcname=f"{name}/input.ms", filter=omit_lock)

    selection = "0,1" if width else "0"
    modes = ("ap", "p", "a") if width is None else ("ap",)
    for mode in modes:
        corrected = root / f"{mode}.ms"
        caltable = root / f"{mode}.cal"
        copy_ms(vis, corrected)
        casa.gaincal(vis=str(corrected), caltable=str(caltable), field="0", spw=selection,
                     gaintype=family, calmode=mode, combine="spw" if width else "",
                     refant="A0", solint="inf", minsnr=0., smodel=[1., 0., 0., 0.])
        reference = solutions(caltable)
        casa.applycal(vis=str(corrected), field="0", spw=selection, gaintable=[str(caltable)],
                      spwmap=[[0, 0]] if width else [], flagbackup=False)
        with opened(corrected) as table:
            selected = table.getcol("FIELD_ID") == 0
            for key in ("FLAG", "FLAG_ROW", "CORRECTED_DATA", "WEIGHT", "SIGMA"):
                reference[f"applied_{key}"] = table.getcol(key)[..., selected]
        outcome = root / f"{mode}.npz"
        np.savez(outcome, **reference)
        archive.add(outcome, arcname=f"{name}/{mode}.npz")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("output", type=Path)
    args = parser.parse_args()
    if casa.version_string() != "6.7.6.14":
        raise RuntimeError("record this fixture with CASA 6.7.6.14")
    windows = [("single", None), ("same-width", 250e6), ("different-width", 125e6)]
    with tempfile.TemporaryDirectory(dir=args.output.resolve().parent) as root:
        with tarfile.open(args.output, "w:gz") as archive:
            for family in ("K", "KCROSS"):
                for window, width in windows:
                    record_window(Path(root), archive, family, window, width)


if __name__ == "__main__":
    main()
