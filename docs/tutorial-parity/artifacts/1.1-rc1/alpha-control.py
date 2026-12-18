#!/usr/bin/env python3
# SPDX-License-Identifier: LGPL-3.0-or-later
"""Run from a new space-free directory with CASA Python and an installed wheel."""

import argparse
import json
import shutil
from pathlib import Path

import casars
import casatasks
import casatools
import numpy as np
from casars import tasks

PRODUCTS = ("pb.tt0", "residual.tt0", "image.tt0", "image.tt1", "alpha", "alpha.error")
SPECTRA = (-0.35, -0.7, 0.5)
FIELDS = {
    "initial": ((80, 0), (0, 0, 0), 508),
    "spectrum": ((80, 0), SPECTRA, 515),
    "separated": ((192, 96), SPECTRA, 472),
}


def column(name, key):
    tool = casatools.table()
    tool.open(str(name))
    try:
        return tool.getcol(key)
    finally:
        tool.close()


def stage(source, vis, offset, slopes):
    shutil.copytree(source, vis)
    u, v, _ = column(vis, "UVW")
    freq = column(vis / "SPECTRAL_WINDOW", "CHAN_FREQ")[:, 0, None]
    scale = freq / freq.mean()

    def phasor(x, y):
        a, b = np.deg2rad(np.array([x, y]) / 3600)
        return np.exp(-2j * np.pi * freq / 299792458 * (u * a + v * b))

    data = (
        10 * scale ** slopes[0] * phasor(1400, 0)
        + 2.5 * scale ** slopes[1]
        + 0.5 * scale ** slopes[2] * phasor(*offset)
    )
    tool = casatools.table()
    tool.open(str(vis), nomodify=False)
    try:
        tool.putcol("DATA", np.array([data, data], dtype=np.complex64))
    finally:
        tool.close()


def read(path):
    image = casatools.image()
    image.open(str(path))
    try:
        return image.getchunk().astype(np.float64), image.getchunk(getmask=True).astype(bool)
    finally:
        image.close()


def run(source, label):
    offset, slopes, count = FIELDS[label]
    folder = Path(label)
    folder.mkdir()
    vis = folder / "input.ms"
    stage(source, vis, offset, slopes)
    products = {}
    for api, name in ((casatasks, "casa"), (tasks, "native")):
        extra = {} if name == "casa" else {"backend": "cpu", "gridprecision": "f64"}
        result = api.tclean(
            vis=str(vis), imagename=str(folder / name), imsize=384, cell="8.0arcsec",
            datacolumn="data", specmode="mfs", deconvolver="mtmfs", nterms=2,
            pblimit=0.2, niter=5, gain=0.1, mask="circle[[192pix,192pix],40pix]",
            weighting="natural", interactive=False, **extra,
        )
        assert result["iterdone"] == 5
        products[name] = {s: read(folder / f"{name}.{s}") for s in PRODUCTS}

    residual, pb = products["casa"]["residual.tt0"]
    intensity, valid = products["casa"]["image.tt0"]
    low, high = 0.1 * residual[pb].max(), 0.1 * residual.max()
    probe = pb & valid & (intensity > low) & (intensity <= high)
    assert probe.sum() == count, (label, probe.sum(), count)
    report = {"discriminating_pixels": int(probe.sum()), "products": {}}
    for key in PRODUCTS:
        ref, mask = products["casa"][key]
        actual, other = products["native"][key]
        assert np.array_equal(mask, other), key
        if key.startswith("alpha"):
            assert mask[probe].all(), key
        error = np.linalg.norm(actual[mask] - ref[mask]) / np.linalg.norm(ref[mask])
        assert error <= 1e-6, (key, error)
        report["products"][key] = {"valid": int(mask.sum()), "nrms": float(error)}
    print(label, json.dumps(report), flush=True)
    return probe


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("refim_point_ms", type=Path, help="Local copy of refim_point.ms")
    args = parser.parse_args()
    assert casatasks.version_string() == "6.7.6.14"
    print(casars.__version__, casars.__file__)
    masks = [run(args.refim_point_ms, label) for label in FIELDS]
    assert np.logical_or.reduce(masks).sum() == 582
