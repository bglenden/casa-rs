#!/usr/bin/env python3
# SPDX-License-Identifier: LGPL-3.0-or-later
"""Check that a flagged linear cube preserves the phase-centre flux of a point source."""

import argparse
from contextlib import chdir
from pathlib import Path

import casatasks
import casatools
import numpy as np

from casars.tasks import tclean as native
from record_casa_returns import make_cal_ms


def centre(name: str) -> np.ndarray:
    reader = casatools.image()
    try:
        reader.open(name)
        data = reader.getchunk()
        return data[data.shape[0] // 2, data.shape[1] // 2, 0, :]
    finally:
        reader.done()


def point_source(vis: str, flagged: bool) -> None:
    table = casatools.table()
    try:
        table.open(vis, nomodify=False)
        # A unit visibility on every physical baseline is a 1 Jy point
        # at the phase centre. Weight and flag metadata cannot change it.
        for column in ("DATA", "WEIGHT", "SIGMA"):
            table.putcol(column, np.ones_like(table.getcol(column)))
        table.putcol("FLAG_ROW", np.zeros_like(table.getcol("FLAG_ROW")))
        flags = np.zeros_like(table.getcol("FLAG"))
        if flagged:
            flags[:, 2::4, ::2] = True
        table.putcol("FLAG", flags)
    finally:
        table.close()


def compare(vis: str, flagged: bool, weighting: str, interpolation: str) -> None:
    results = {}
    for name, task in (("casa", casatasks.tclean), ("native", native)):
        base = f"{name}-{flagged}-{weighting}-{interpolation}"
        task(
            vis=vis, imagename=base, field="FLUX", datacolumn="data",
            imsize=64, cell="1arcsec", specmode="cube", nchan=4, width=4,
            weighting=weighting, robust=0.5, perchanweightdensity=True,
            interpolation=interpolation, niter=0, restoration=False,
            restart=False, interactive=False,
        )
        peaks, weights = centre(base + ".residual"), centre(base + ".sumwt")
        assert peaks.shape == weights.shape == (4,)
        assert np.all(np.isfinite(weights) & (weights > 0))
        print(base, "peak", peaks, "sumwt", weights, flush=True)
        results[name] = peaks, weights
    native_peak, native_weight = results["native"]
    casa_peak, casa_weight = results["casa"]
    np.testing.assert_allclose(native_peak, 1.0, rtol=2e-6)
    # Both grid the same visibility samples. Only the normalization differs.
    np.testing.assert_allclose(native_peak * native_weight, casa_peak * casa_weight, rtol=2e-6)
    if flagged and weighting == "briggs" and interpolation == "linear":
        # CASA 6.7.6.14 PSF-only flag mismatch. See docs/CASA (C++) bugs.md.
        np.testing.assert_allclose(casa_peak, 0.57669461, atol=2e-6)
        np.testing.assert_allclose(native_weight, 79.640366, rtol=2e-6)
    else:
        np.testing.assert_allclose(casa_peak, 1.0, rtol=2e-6)
        np.testing.assert_allclose(native_weight, casa_weight, rtol=2e-6)


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--work", type=Path, required=True)
    args = parser.parse_args()
    assert casatasks.version_string() == "6.7.6.14"
    args.work.mkdir()
    with chdir(args.work):
        vis = "point.ms"
        make_cal_ms(vis, channels=16)
        for flagged in (False, True):
            point_source(vis, flagged)
            for weighting, interpolation in (("briggs", "linear"), ("natural", "linear"), ("briggs", "nearest")):
                compare(vis, flagged, weighting, interpolation)


if __name__ == "__main__":
    main()
