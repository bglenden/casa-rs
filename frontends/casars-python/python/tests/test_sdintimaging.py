"""SDINT comparisons beyond the upstream centre-pixel checks (#2750)."""

import os
import shutil
from pathlib import Path

import numpy as np
import pytest
from casars import tasks


def test_missing_visibility():
    with pytest.raises(AssertionError, match="vis"):
        tasks.sdintimaging()


def test_standard_taylor_planes(tmp_path, monkeypatch):
    root = os.getenv("CASA_RS_TESTDATA_ROOT")
    if not root:
        pytest.skip("set CASA_RS_TESTDATA_ROOT for the refim_point fixture")
    casa = pytest.importorskip("casatasks")
    tools = pytest.importorskip("casatools")
    monkeypatch.chdir(tmp_path)
    shutil.copytree(Path(root) / "unittest/tclean/refim_point.ms", "input.ms")
    options = {
        "vis": "input.ms",
        "usedata": "int",
        "imsize": 200,
        "cell": "10arcsec",
        "nchan": 5,
        "reffreq": "1.5GHz",
        "start": "1GHz",
        "width": "200MHz",
        "interpolation": "nearest",
        "specmode": "mfs",
        "niter": 10,
        "cycleniter": 5,
        "gridder": "standard",
        "deconvolver": "mtmfs",
        "scales": [0],
        "dishdia": 100.0,
    }
    reference = casa.sdintimaging(imagename="oracle", **options)
    actual = tasks.sdintimaging(imagename="native", **options)
    assert actual["iterdone"] == reference["iterdone"] == 10

    def read(prefix, product):
        image = tools.image()
        try:
            image.open(f"{prefix}.joint.multiterm.{product}")
            coords = image.coordsys()
            try:
                return (
                    image.getchunk(),
                    coords.referencevalue()["numeric"],
                    coords.increment()["numeric"],
                )
            finally:
                coords.done()
        finally:
            image.done()

    for product in (
        "psf.tt0",
        "psf.tt1",
        "residual.tt0",
        "model.tt0",
        "image.tt0",
        "image.tt1",
        "pb.tt0",
    ):
        expected, ref, step = read("oracle", product)
        pixels, value, increment = read("native", product)
        np.testing.assert_allclose(value, ref, rtol=1e-8)
        np.testing.assert_allclose(increment, step, rtol=1e-8)
        assert np.linalg.norm(pixels - expected) <= 0.001 * np.linalg.norm(expected), (
            product
        )
