#!/usr/bin/env python3
# SPDX-License-Identifier: LGPL-3.0-or-later
"""Generate CASA references for multi-tile impbcor and imsubimage SIGINT tests."""

import argparse
import os
from pathlib import Path
import shutil
import sys

import casatasks
import casatools
import numpy as np

from impbcor_oracle import version_string
from imsubimage_oracle import casatasks as subimage_oracle

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT / "frontends/casars-python/python/tests"))
from selected_image_fixture import case_parameters, make_inputs


def write_reference(case, arguments):
    outfile = f"{case}.out"
    task = casatasks.impbcor if case == "pbcor" else subimage_oracle.imsubimage
    task(outfile=outfile, **arguments)
    ia = casatools.image()
    assert ia.open(outfile)
    try:
        coords = ia.coordsys()
        try:
            np.savez_compressed(
                f"{case}.npz", pixels=ia.getchunk(), mask=ia.getchunk(getmask=True),
                crpix=coords.referencepixel()["numeric"],
                cdelt=coords.increment()["numeric"], stokes=coords.stokes(),
            )
        finally:
            coords.done()
    finally:
        ia.done()
    shutil.rmtree(outfile)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("destination", type=Path)
    parser.add_argument("--bench", action="store_true")
    args = parser.parse_args()
    assert version_string() == subimage_oracle.version_string() == "6.7.6.14"
    destination = args.destination.resolve()
    destination.mkdir(parents=True)
    os.chdir(destination)
    casatasks.casalog.setlogfile(str(destination / "casa.log"))
    make_inputs(casatools, destination, (768, 512, 2, 8) if args.bench else (384, 256, 2, 8))
    for case in ("pbcor", "contiguous", "strided"):
        options = case_parameters(case)
        if args.bench:
            if case == "strided":
                continue
            options["box"] = "2,3,765,508"
        write_reference(case, options)


if __name__ == "__main__":
    main()
