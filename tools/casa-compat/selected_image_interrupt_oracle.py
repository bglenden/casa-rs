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

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT / "frontends/casars-python/python/tests"))
from selected_image_fixture import LOWER, STRIDE, UPPER, make_inputs, pbcor_parameters, subimage_parameters


def write_reference(task, case, arguments):
    outfile = f"{case}.out"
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
    assert version_string() == "6.7.6.14"
    destination = args.destination.resolve()
    destination.mkdir(parents=True)
    os.chdir(destination)
    casatasks.casalog.setlogfile(str(destination / "casa.log"))
    make_inputs(casatools, destination, (768, 512, 2, 8) if args.bench else (384, 256, 2, 8))
    options = pbcor_parameters()
    if args.bench:
        options["box"] = "2,3,765,508"
    write_reference(casatasks.impbcor, "pbcor", options)
    options = subimage_parameters("contiguous")
    if args.bench:
        options["box"] = "2,3,765,508"
    write_reference(casatasks.imsubimage, "contiguous", options)
    if args.bench:
        options.pop("mask")
        write_reference(casatasks.imsubimage, "contiguous-plain", options)
    else:
        rg = casatools.regionmanager()
        try:
            assert rg.tofile("stride.rgn", rg.box(blc=LOWER, trc=UPPER, inc=STRIDE))
        finally:
            rg.done()
        write_reference(casatasks.imsubimage, "strided", subimage_parameters("strided"))


if __name__ == "__main__":
    main()
